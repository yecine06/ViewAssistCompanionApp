# Luna voice (fork)

This fork lets a device talk to a Luna server (a private voice and home assistant backend) instead of the Home Assistant Assist pipeline. Everything else (wake word, arbitration between devices, View Assist display, media, sensors) is upstream VACA.

## What changes

After the device wins wake word arbitration, `Satellite.handleWakeWordDetection` starts a `luna/LunaVoiceSession` instead of a `SatelliteAudioPipeline`:

1. `POST <lunaUrl>/v1/calls` with the device's satellite token places a call.
2. `GET <lunaUrl>/v1/calls/<id>/audio` opens a WebSocket. The device sends `{"type":"audio","data":<base64 PCM16 mono 16 kHz>}` frames (the microphone's own format, starting with the audio kept since the wake word) and plays the `audio` frames it receives (PCM16 mono, rate in `mime`, 24 kHz). `interrupted` drops what is queued, `end` finishes once the queued voice has played.
3. The server relays both ways to Gemini Live, so speech is recognised and answered while it streams, with no separate STT, agent and TTS steps. It hangs up by itself after a few seconds of silence.

If the server can't take the call (unreachable, busy, out of daily time), the request goes to the Assist pipeline with the kept audio, as if the fork were not there.

Known limit: the microphone is not sent while Luna's voice plays, because no speaker reference is fed to the echo canceller; saying the wake word again interrupts her.

## Build

Same as upstream (`./gradlew assembleDebug`, JDK 21, Android SDK 36, a `app/google-services.json` for the package `com.msp1974.vacompanion.luna`), plus Gradle properties that are never committed:

| Property | Purpose |
|---|---|
| `lunaUrl` | Luna server, e.g. `https://luna.example.org` |
| `lunaToken` | this device's satellite token (`LUNA_SATELLITES` on the server) |
| `lunaHostIp` | optional: address to use when the device's DNS can't resolve the server's host name (the name is kept for TLS) |

Without `lunaUrl` and `lunaToken` the app behaves like upstream.

```bash
./gradlew assembleDebug -PlunaUrl=https://luna.example.org -PlunaToken=… -PlunaHostIp=192.0.2.10
```

## Install beside the official app

The fork's package is `com.msp1974.vacompanion.luna`, so the official app can stay installed, disabled, as the way back.

```bash
adb shell pm disable-user --user 0 com.msp1974.vacompanion
adb install -r -g app/build/outputs/apk/debug/vaca-*-luna-debug.apk
adb shell cmd package set-home-activity com.msp1974.vacompanion.luna/com.msp1974.vacompanion.MainActivity
adb shell appops set com.msp1974.vacompanion.luna WRITE_SETTINGS allow
adb shell cmd notification allow_dnd com.msp1974.vacompanion.luna
```

During onboarding, enter the same device ID (UUID) as the official app: Home Assistant and View Assist then see the same device. The web view has no Home Assistant session: log in again on the device.

Back to the official app:

```bash
adb shell pm enable com.msp1974.vacompanion
adb shell cmd package set-home-activity com.msp1974.vacompanion/com.msp1974.vacompanion.MainActivity
adb shell pm disable-user --user 0 com.msp1974.vacompanion.luna
```

The version is suffixed `+luna` (build metadata), not `-luna`: a pre-release suffix would make it lower than the minimum version the Home Assistant integration requires, and the app would refuse to connect.
