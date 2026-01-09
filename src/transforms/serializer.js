'use strict'

const { ProtoDef, Serializer } = require('protodef')
const Transform = require('readable-stream').Transform

// RN_PATCH: tolerant full packet parser
// protodef's FullPacketParser propagates parse errors via cb(err), which destroys the stream.
// In RN, a single malformed packet (e.g. declare_recipes from some proxies/plugins) would then starve keep_alive
// and the server closes the socket. This parser drops the bad packet but keeps the stream alive.
class TolerantFullPacketParser extends Transform {
  // RN_PATCH: skip heavy packets by name
  // If `packetsToParse[name] === false`, we emit `{ name, params: { __skipped: true, raw } }` without decoding.
  // This is a performance optimization for RN/mobile; it preserves framing and packet names.
  constructor (proto, mainType, noErrorLogging = false, packetIdToName = null, packetsToParse = null) {
    super({ readableObjectMode: true })
    this.proto = proto
    this.mainType = mainType
    this.noErrorLogging = noErrorLogging
    this.packetIdToName = packetIdToName
    this.packetsToParse = packetsToParse
    this._readVarInt = require('protodef').types.varint[0]
  }

  _transform (chunk, enc, cb) {
    // RN_PATCH: parse budget yield
    const __rnBudgetMs = (this.packetsToParse && Number.isFinite(this.packetsToParse.__rnParseBudgetMs))
      ? this.packetsToParse.__rnParseBudgetMs
      : 0
    if (__rnBudgetMs > 0) {
      const __rnNow = (typeof globalThis !== 'undefined' && globalThis.performance && typeof globalThis.performance.now === 'function')
        ? () => globalThis.performance.now()
        : () => Date.now()
      if (this.__rnSliceStart == null) this.__rnSliceStart = __rnNow()
      const __rnCb = cb
      cb = () => {
        const __elapsed = __rnNow() - this.__rnSliceStart
        if (__elapsed >= __rnBudgetMs) {
          this.__rnSliceStart = null
          return setTimeout(__rnCb, 0)
        }
        return __rnCb()
      }
    }
    // Fast path: skip selected packets by name to avoid heavy decoding work.
    if (this.packetIdToName && this.packetsToParse && chunk && chunk.length) {
      try {
        const { value: packetId, size: idSize } = this._readVarInt(chunk, 0)
        const name = this.packetIdToName[packetId]
        if (name && this.packetsToParse[name] === false) {
          const skipped = {
            data: { name, params: { __skipped: true, raw: chunk.slice(idSize) } },
            metadata: { size: chunk.length },
            buffer: chunk,
            fullBuffer: chunk
          }
          this.push(skipped)
          return cb()
        }
      } catch {}
    }

    try {
      // RN_PATCH: parse timing
      const __rnT0 = (typeof globalThis !== 'undefined' && globalThis.performance && typeof globalThis.performance.now === 'function')
        ? globalThis.performance.now()
        : Date.now()
      const packet = this.proto.parsePacketBuffer(this.mainType, chunk)
      const __rnT1 = (typeof globalThis !== 'undefined' && globalThis.performance && typeof globalThis.performance.now === 'function')
        ? globalThis.performance.now()
        : Date.now()
      const __rnMs = __rnT1 - __rnT0
      if (typeof __DEV__ !== 'undefined' && __DEV__ && __rnMs > 50) {
        // Throttle logs: in RN dev builds, frequent console logs can become the main bottleneck and
        // starve keep_alive processing, leading to server-side timeouts and socket closes.
        const now = __rnT1
        const last = this.__rnLastSlowParseAt || 0
        if (now - last >= 2000) {
          const suppressed = this.__rnSuppressedSlowParseCount || 0
          this.__rnLastSlowParseAt = now
          this.__rnSuppressedSlowParseCount = 0
          console.log('[minecraft-protocol] slow parse', {
            name: packet?.data?.name,
            ms: __rnMs,
            bytes: chunk.length,
            suppressed,
          })
        } else {
          this.__rnSuppressedSlowParseCount = (this.__rnSuppressedSlowParseCount || 0) + 1
        }
      }
      if (packet.metadata.size !== chunk.length && !this.noErrorLogging) {
        console.log('Chunk size is ' + chunk.length + ' but only ' + packet.metadata.size + ' was read ; partial packet : ' +
          JSON.stringify(packet.data) + '; buffer :' + chunk.toString('hex'))
      }
      this.push(packet)
      return cb()
    } catch (e) {
      if (e && e.partialReadError) {
        if (!this.noErrorLogging) console.log(e.stack)
        return cb()
      }
      if (e) e.buffer = chunk
      // Emit error for diagnostics, but do not fail the transform.
      process.nextTick(() => this.emit('error', e))
      return cb()
    }
  }
}
const { ProtoDefCompiler } = require('protodef').Compiler

const nbt = require('prismarine-nbt')
const minecraft = require('../datatypes/minecraft')
const states = require('../states')
const merge = require('lodash.merge')

const minecraftData = require('minecraft-data')
const protocols = {}

function createProtocol (state, direction, version, customPackets, compiled = false) {
  // RN_PATCH: customPackets cache key
  // The upstream cache key ignores customPackets, which can make overrides (e.g. declare_recipes restBuffer)
  // silently stop applying if the protocol is created once without them.

  const mcData = minecraftData(version)
  const versionInfo = minecraftData.versionsByMinecraftVersion.pc[version]

  const stableStringify = (value) => {
    if (value == null) return 'null'
    if (typeof value !== 'object') return JSON.stringify(value)
    if (Array.isArray(value)) return `[${value.map(stableStringify).join(',')}]`
    const keys = Object.keys(value).sort()
    return `{${keys.map((k) => `${JSON.stringify(k)}:${stableStringify(value[k])}`).join(',')}}`
  }

  const customForMajor = customPackets?.[mcData.version.majorVersion] ?? null
  const customSignature = customForMajor ? stableStringify(customForMajor) : ''
  let hash = 0
  for (let i = 0; i < customSignature.length; i++) hash = ((hash << 5) - hash + customSignature.charCodeAt(i)) | 0
  const key = `${state};${direction};${version}${compiled ? ';c' : ''}${customSignature ? `;cp=${hash}` : ''}`
  if (protocols[key]) { return protocols[key] }

  if (mcData === null) {
    throw new Error(`No data available for version ${version}`)
  } else if (versionInfo && versionInfo.version !== mcData.version.version) {
    // The protocol version returned by node-minecraft-data constructor does not match the data in minecraft-data's protocolVersions.json
    throw new Error(`Unsupported protocol version '${versionInfo.version}' (attempted to use '${mcData.version.version}' data); try updating your packages with 'npm update'`)
  }

  // Protocol definitions are AST-like tuples expressed as arrays (e.g. ['container', [...]]). lodash.merge()
  // merges arrays by index, which corrupts protocol definitions when overriding with `customPackets`.
  // We merge objects recursively but always replace arrays.
  const mergeReplaceArrays = (base, override) => {
    if (override == null) return base
    if (Array.isArray(override)) return override
    if (Array.isArray(base)) return override
    if (base && typeof base === 'object' && override && typeof override === 'object') {
      const out = { ...base }
      for (const key of Object.keys(override)) {
        out[key] = mergeReplaceArrays(base[key], override[key])
      }
      return out
    }
    return override
  }

  const mergedProtocol = mergeReplaceArrays(
    mcData.protocol,
    customForMajor ?? {}
  )

  if (compiled) {
    const compiler = new ProtoDefCompiler()
    compiler.addTypes(require('../datatypes/compiler-minecraft'))
    compiler.addProtocol(mergedProtocol, [state, direction])
    nbt.addTypesToCompiler('big', compiler)
    const proto = compiler.compileProtoDefSync()
    protocols[key] = proto
    return proto
  }

  const proto = new ProtoDef(false)
  proto.addTypes(minecraft)
  proto.addProtocol(mergedProtocol, [state, direction])
  nbt.addTypesToInterpreter('big', proto)
  protocols[key] = proto
  return proto
}

function createSerializer ({ state = states.HANDSHAKING, isServer = false, version, customPackets, compiled = false } = {}) {
  return new Serializer(createProtocol(state, !isServer ? 'toServer' : 'toClient', version, customPackets, compiled), 'packet')
}

function createDeserializer ({ state = states.HANDSHAKING, isServer = false, version, customPackets, compiled = false, noErrorLogging = false, packetsToParse } = {}) {
  // RN_PATCH: skip heavy packets by name
  const mcData = minecraftData(version)
  const direction = isServer ? 'toServer' : 'toClient'
  const mappings = mcData?.protocol?.[state]?.[direction]?.types?.packet?.[1]?.[0]?.type?.[1]?.mappings
  const packetIdToName = {}
  if (mappings && typeof mappings === 'object') {
    for (const [k, v] of Object.entries(mappings)) {
      const id = typeof k === 'string' && k.startsWith('0x') ? parseInt(k, 16) : Number(k)
      if (Number.isFinite(id)) packetIdToName[id] = v
    }
  }

  return new TolerantFullPacketParser(
    createProtocol(state, direction, version, customPackets, compiled),
    'packet',
    noErrorLogging,
    packetIdToName,
    packetsToParse
  )
}

module.exports = {
  createSerializer,
  createDeserializer
}
