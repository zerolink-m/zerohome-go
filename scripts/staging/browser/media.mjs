import assert from 'node:assert/strict'
import { createRequire } from 'node:module'

const [playwright, executablePath, origin, endpoint] = process.argv.slice(2)
assert.match(origin, /^http:\/\/127\.0\.0\.1:\d+$/)
const { chromium } = createRequire(import.meta.url)(playwright)
const browser = await chromium.launch({
  executablePath,
  timeout: 8000,
  args: ['--allow-loopback-in-peer-connection', '--disable-features=WebRtcHideLocalIpsWithMdns'],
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
    let timer
    try {
      return await new Promise((resolve, reject) => {
        const fail = (why) => reject(new Error(`${phase}: ${why} (peer=${peer.connectionState}, ICE=${peer.iceConnectionState})`))
        timer = setTimeout(() => fail('playback timed out'), 12000)
        ws.onerror = () => fail('WebSocket error')
        ws.onclose = ({ code }) => fail(`WebSocket closed (${code})`)
        video.onerror = () => fail(`media error ${video.error?.code}`)
        peer.onconnectionstatechange = () => {
          if (peer.connectionState === 'failed') fail('peer connection failed')
        }
        ws.onmessage = async ({ data }) => {
          try {
            const { type, sdp, message } = JSON.parse(data)
            if (type !== 'offer') throw new Error(message ?? `unexpected signal: ${type}`)
            phase = 'building browser answer'
            await peer.setRemoteDescription({ type, sdp })
            await peer.setLocalDescription(await peer.createAnswer())
            // Send a complete answer; this smoke does not test trickle ICE.
            if (peer.iceGatheringState !== 'complete') {
              await new Promise((done) => {
                peer.onicegatheringstatechange = () => {
                  if (peer.iceGatheringState === 'complete') done()
                }
              })
            }
            phase = 'waiting for decoded video frames'
            ws.send(JSON.stringify(peer.localDescription))
          } catch (error) {
            fail(error.message)
          }
        }
        peer.ontrack = ({ track }) => {
          video.srcObject = new MediaStream([track])
          video.play().then(() => {
            let firstTime
            let frames = 0
            const onFrame = (_, { mediaTime }) => {
              firstTime ??= mediaTime
              frames++
              if (frames >= 5 && mediaTime - firstTime >= 0.25) {
                resolve({ frames, elapsed: mediaTime - firstTime, width: video.videoWidth, height: video.videoHeight })
              } else {
                video.requestVideoFrameCallback(onFrame)
              }
            }
            video.requestVideoFrameCallback(onFrame)
          }).catch((error) => fail(error.message))
        }
      })
    } finally {
      clearTimeout(timer)
      ws.close()
      peer.close()
      video.srcObject = null
    }
  }, endpoint)
  assert.equal(result.width, 16, 'fixture video width')
  assert.equal(result.height, 16, 'fixture video height')
  console.log(`PASS: Chromium presented ${result.frames} synthetic VP8 frames (${result.width}x${result.height}, ${result.elapsed.toFixed(2)}s media advance) via Go WebSocket/WebRTC; no React`)
} finally {
  await browser.close()
}
