import assert from 'node:assert/strict'
import { createRequire } from 'node:module'

const [playwright, executablePath, origin, endpoint] = process.argv.slice(2)
assert.match(origin, /^http:\/\/127\.0\.0\.1:\d+$/)
const { chromium } = createRequire(import.meta.url)(playwright)
const browser = await chromium.launch({
  executablePath,
  timeout: 8000,
  // Disable output at the browser level, not on the media element: the
  // remote audio track still needs a playout sink to drive decoding.
  args: ['--allow-loopback-in-peer-connection', '--disable-features=WebRtcHideLocalIpsWithMdns',
    '--autoplay-policy=no-user-gesture-required', '--disable-audio-output', '--mute-audio'],
})
try {
  const page = await browser.newPage({ serviceWorkers: 'block' })
  const response = await page.goto(origin, { timeout: 5000 })
  assert.equal(response.status(), 200, 'fixture document status')
  const result = await page.evaluate(async (endpoint) => {
    const video = document.querySelector('video')
    const peer = new RTCPeerConnection({ iceServers: [] })
    const ws = new WebSocket(new URL(endpoint, location.href.replace(/^http:/, 'ws:')))
    let phase = 'waiting for offer'
    let deadline, poll, frameCallback
    let firstTime, elapsed = 0, frames = 0
    let audio
    try {
      return await new Promise((resolve, reject) => {
        const fail = (why) => reject(new Error(`${phase}: ${why} (peer=${peer.connectionState}, ICE=${peer.iceConnectionState}, videoFrames=${frames}, audio=${JSON.stringify(audio)})`))
        deadline = setTimeout(() => fail('decode evidence timed out'), 12000)
        ws.onerror = () => fail('WebSocket error')
        ws.onclose = ({ code }) => fail(`WebSocket closed (${code})`)
        peer.onconnectionstatechange = () => {
          if (peer.connectionState === 'failed') fail('peer connection failed')
        }
        video.onerror = () => fail(`media error ${video.error?.code}`)
        const stream = new MediaStream()
        video.srcObject = stream
        peer.ontrack = ({ track }) => {
          stream.addTrack(track)
          if (track.kind !== 'video') return
          const onFrame = (_, { mediaTime }) => {
            firstTime ??= mediaTime
            frames++
            elapsed = mediaTime - firstTime
            frameCallback = video.requestVideoFrameCallback(onFrame)
          }
          frameCallback = video.requestVideoFrameCallback(onFrame)
          video.play().catch((error) => fail(error.message))
        }
        const checkDecode = async () => {
          try {
            const stats = await peer.getStats()
            const inbound = [...stats.values()].find((s) => s.type === 'inbound-rtp' && s.kind === 'audio')
            if (inbound) {
              const { totalSamplesReceived, concealedSamples, totalAudioEnergy, totalSamplesDuration } = inbound
              audio = {
                codec: stats.get(inbound.codecId)?.mimeType,
                nonConcealed: totalSamplesReceived - concealedSamples,
                duration: totalSamplesDuration,
                rms: Math.sqrt(totalAudioEnergy / totalSamplesDuration),
              }
              // Packet arrival or track negotiation alone is not decode evidence.
              // Require at least 200 ms of non-concealed samples and non-silent
              // decoded energy (normalized PCM RMS), before any output device.
              if (audio.codec?.toLowerCase() === 'audio/opus' && audio.nonConcealed >= 9600 &&
                  audio.duration >= 0.2 && Number.isFinite(audio.rms) && audio.rms > 0.01 &&
                  frames >= 5 && elapsed >= 0.25) {
                resolve({ audio, frames, elapsed, width: video.videoWidth, height: video.videoHeight })
                return
              }
            }
            if (peer.connectionState !== 'closed') poll = setTimeout(checkDecode, 100)
          } catch (error) {
            fail(error.message)
          }
        }
        ws.onmessage = async ({ data }) => {
          try {
            const { type, sdp, message } = JSON.parse(data)
            if (type !== 'offer' || phase !== 'waiting for offer') throw new Error(message ?? `unexpected signal: ${type}`)
            phase = 'building browser answer'
            await peer.setRemoteDescription({ type, sdp })
            await peer.setLocalDescription(await peer.createAnswer())
            // Gather a complete answer; this test does not exercise trickle ICE.
            if (peer.iceGatheringState !== 'complete') {
              await new Promise((done) => {
                peer.onicegatheringstatechange = () => {
                  if (peer.iceGatheringState === 'complete') done()
                }
              })
            }
            phase = 'waiting for decoded audio and presented video'
            ws.send(JSON.stringify(peer.localDescription))
            poll = setTimeout(checkDecode, 100)
          } catch (error) {
            fail(error.message)
          }
        }
      })
    } finally {
      clearTimeout(deadline)
      clearTimeout(poll)
      if (frameCallback !== undefined) video.cancelVideoFrameCallback(frameCallback)
      ws.close()
      peer.close()
      video.srcObject = null
    }
  }, endpoint)
  assert.equal(result.width, 16, 'fixture video width')
  assert.equal(result.height, 16, 'fixture video height')
  console.log(`PASS: Chromium decoded synthetic Opus (${result.audio.nonConcealed} non-concealed samples, ${result.audio.duration.toFixed(2)}s, RMS ${result.audio.rms.toFixed(4)}) and presented ${result.frames} synthetic VP8 frames (${result.width}x${result.height}, ${result.elapsed.toFixed(2)}s media advance) via Go WebSocket/WebRTC; muted output, no React`)
} finally {
  await browser.close()
}
