import assert from 'node:assert/strict'
import { createRequire } from 'node:module'

const [playwright, executablePath, origin] = process.argv.slice(2)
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
  const result = await page.evaluate(async () => {
    const video = document.querySelector('video')
    const response = await fetch('/offer')
    if (!response.ok) throw new Error(`offer HTTP ${response.status}`)
    const { offer, iceServers } = await response.json()
    if (iceServers.length !== 1 || iceServers[0].urls?.length !== 1 ||
        iceServers[0].urls[0] !== 'turn:127.0.0.1:3478?transport=udp') {
      throw new Error('expected exactly one local UDP TURN server')
    }
    const peer = new RTCPeerConnection({ iceServers, iceTransportPolicy: 'relay' })
    let phase = 'gathering browser relay candidates'
    let timer
    let frameCallback
    let iceError
    peer.onicecandidateerror = ({ errorCode }) => { iceError = errorCode }
    const timedOut = new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(`${phase}: timed out (peer=${peer.connectionState}, ICE=${peer.iceConnectionState}, ICE error=${iceError})`)), 12000)
    })
    const run = async () => {
      let receiver
      const playback = new Promise((resolve, reject) => {
        peer.ontrack = async ({ track, receiver: videoReceiver }) => {
          try {
            if (track.kind !== 'video') throw new Error('expected a video track only')
            receiver = videoReceiver
            video.srcObject = new MediaStream([track])
            await video.play()
            let firstTime
            let frames = 0
            const onFrame = (_, { mediaTime }) => {
              firstTime ??= mediaTime
              frames++
              if (frames >= 5 && mediaTime - firstTime >= 0.25) {
                resolve({ frames, elapsed: mediaTime - firstTime, width: video.videoWidth, height: video.videoHeight })
              } else {
                frameCallback = video.requestVideoFrameCallback(onFrame)
              }
            }
            frameCallback = video.requestVideoFrameCallback(onFrame)
          } catch (error) {
            reject(error)
          }
        }
      })
      // Negotiate and start playback concurrently with a single bounded wait.
      const negotiate = async () => {
        await peer.setRemoteDescription(offer)
        await peer.setLocalDescription(await peer.createAnswer())
        await new Promise((resolve) => {
          peer.onicegatheringstatechange = () => {
            if (peer.iceGatheringState === 'complete') resolve()
          }
          peer.onicegatheringstatechange()
        })
        if (!/^a=candidate:.* typ relay\b/m.test(peer.localDescription.sdp)) {
          throw new Error(`browser gathered no relay candidate (ICE error=${iceError})`)
        }
        phase = 'waiting for decoded video'
        const answer = await fetch('/answer', {
          method: 'POST', headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(peer.localDescription),
        })
        if (!answer.ok) throw new Error(`answer HTTP ${answer.status}`)
      }
      const [presented] = await Promise.all([playback, negotiate()])
      phase = 'checking the selected pair for inbound video'
      const stats = await peer.getStats()
      const inbound = [...stats.values()].find((s) => s.type === 'inbound-rtp' && s.kind === 'video' && s.trackIdentifier === receiver.track.id)
      if (!(inbound?.framesDecoded >= 5)) throw new Error(`expected decoded inbound video, got ${inbound?.framesDecoded} frames`)
      const transport = stats.get(inbound.transportId)
      const pair = stats.get(transport?.selectedCandidatePairId)
      if (pair?.state !== 'succeeded' || !pair.nominated || !(pair.bytesReceived > 0)) {
        throw new Error('video transport did not select a working ICE pair')
      }
      const local = stats.get(pair.localCandidateId)
      const remote = stats.get(pair.remoteCandidateId)
      for (const candidate of [local, remote]) {
        if (candidate?.candidateType !== 'relay' || candidate.protocol !== 'udp' ||
            !(candidate.port >= 49160 && candidate.port <= 49169)) {
          throw new Error(`selected a candidate outside the coturn relay range: ${candidate?.candidateType}/${candidate?.protocol}:${candidate?.port}`)
        }
      }
      const pionResponse = await fetch('/pair')
      if (!pionResponse.ok) throw new Error(`Pion pair check: ${await pionResponse.text()}`)
      const [pionLocal, pionRemote] = await pionResponse.json()
      if (local.port !== pionRemote || remote.port !== pionLocal) {
        throw new Error('Pion and Chromium selected different relay allocations')
      }
      return { ...presented, decoded: inbound.framesDecoded, localPort: local.port, remotePort: remote.port }
    }
    try {
      return await Promise.race([run(), timedOut])
    } finally {
      clearTimeout(timer)
      if (frameCallback !== undefined) video.cancelVideoFrameCallback(frameCallback)
      peer.close()
      video.srcObject = null
    }
  })
  assert.equal(result.width, 16, 'fixture video width')
  assert.equal(result.height, 16, 'fixture video height')
  console.log(`PASS: Pion and Chromium selected the same relay/relay UDP pair (Chromium local ${result.localPort}, Pion local ${result.remotePort})`)
  console.log(`PASS: Chromium decoded ${result.decoded} and presented ${result.frames} synthetic VP8 frames (${result.width}x${result.height}, ${result.elapsed.toFixed(2)}s media advance)`)
} finally {
  await browser.close()
}
