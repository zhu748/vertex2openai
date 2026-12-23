/* Optional, locally synthesized interface sounds. */
(() => {
  'use strict';
  const $ = (id) => document.getElementById(id);
  let sfxEnabled = false;
  try {
    sfxEnabled = localStorage.getItem('ap2a_sfx') === '1';
  } catch {
    // Storage may be disabled. Sound stays off until explicitly enabled.
  }
  let audioCtx = null;
  let audioMaster = null;
  let noiseBuf = null;

  function ensureAudioGraph() {
    const AC = window.AudioContext || window.webkitAudioContext;
    if (!AC) return false;
    if (!audioCtx) {
      audioCtx = new AC();
      const comp = audioCtx.createDynamicsCompressor();
      comp.threshold.value = -16;
      comp.knee.value = 18;
      comp.ratio.value = 4;
      comp.attack.value = 0.003;
      comp.release.value = 0.12;
      const gain = audioCtx.createGain();
      gain.gain.value = 0.85;
      comp.connect(gain);
      gain.connect(audioCtx.destination);
      audioMaster = comp;

      const len = Math.floor(audioCtx.sampleRate * 0.25);
      noiseBuf = audioCtx.createBuffer(1, len, audioCtx.sampleRate);
      const data = noiseBuf.getChannelData(0);
      for (let i = 0; i < len; i++) data[i] = Math.random() * 2 - 1;
    }
    return true;
  }

  function syncSfxUi() {
    const onIcon = `<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><polygon points="11 5 6 9 2 9 2 15 6 15 11 19 11 5"/><path d="M15.54 8.46a5 5 0 0 1 0 7.07"/><path d="M19.07 4.93a10 10 0 0 1 0 14.14"/></svg>`;
    const offIcon = `<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><polygon points="11 5 6 9 2 9 2 15 6 15 11 19 11 5"/><line x1="23" y1="9" x2="17" y2="15"/><line x1="17" y1="9" x2="23" y2="15"/></svg>`;
    const sBtn = $('sideSfxBtn');
    if (sBtn) {
      const label = `触控音效：${sfxEnabled ? '开' : '关'}`;
      sBtn.classList.toggle('sfx-on', sfxEnabled);
      sBtn.setAttribute('aria-pressed', sfxEnabled ? 'true' : 'false');
      sBtn.setAttribute('aria-label', label);
      sBtn.setAttribute('title', label);
      sBtn.innerHTML = `${sfxEnabled ? onIcon : offIcon}<span class="sr-only" id="sideSfxText">${label}</span>`;
    }
    const mSheetSfx = $('mobSheetSfxBtn');
    if (mSheetSfx) {
      mSheetSfx.classList.toggle('is-on', sfxEnabled);
      mSheetSfx.setAttribute('aria-pressed', sfxEnabled ? 'true' : 'false');
      mSheetSfx.innerHTML = `${sfxEnabled ? onIcon : offIcon}<span id="mobSheetSfxText">触控音效：${sfxEnabled ? '开' : '关'}</span>`;
    }
  }

  function playThemeSfx(themeId, kind) {
    if (!sfxEnabled) return;
    try {
      if (!ensureAudioGraph()) return;
      const emit = () => {
        const now = audioCtx.currentTime;
        const th = themeId;
        const k = kind || 'light';

        const tone = (type, f0, f1, dur, vol, delay, lpHz) => {
          const osc = audioCtx.createOscillator();
          const g = audioCtx.createGain();
          const t0 = now + (delay || 0);
          osc.type = type;
          osc.frequency.setValueAtTime(f0, t0);
          if (f1 !== f0) osc.frequency.exponentialRampToValueAtTime(Math.max(36, f1), t0 + dur);
          g.gain.setValueAtTime(0.0001, t0);
          g.gain.linearRampToValueAtTime(vol, t0 + 0.004);
          g.gain.exponentialRampToValueAtTime(0.0001, t0 + dur);
          if (lpHz) {
            const flt = audioCtx.createBiquadFilter();
            flt.type = 'lowpass';
            flt.frequency.setValueAtTime(lpHz, t0);
            osc.connect(flt);
            flt.connect(g);
          } else {
            osc.connect(g);
          }
          g.connect(audioMaster);
          osc.start(t0);
          osc.stop(t0 + dur + 0.015);
        };

        const noise = (dur, vol, delay, fType, f0, f1, q) => {
          if (!noiseBuf) return;
          const src = audioCtx.createBufferSource();
          src.buffer = noiseBuf;
          const flt = audioCtx.createBiquadFilter();
          const g = audioCtx.createGain();
          const t0 = now + (delay || 0);
          flt.type = fType || 'bandpass';
          flt.Q.value = q || 2.0;
          flt.frequency.setValueAtTime(f0 || 1600, t0);
          if (f1 && f1 !== f0)
            flt.frequency.exponentialRampToValueAtTime(Math.max(80, f1), t0 + dur);
          g.gain.setValueAtTime(0.0001, t0);
          g.gain.linearRampToValueAtTime(vol, t0 + Math.min(0.008, dur * 0.25));
          g.gain.exponentialRampToValueAtTime(0.0001, t0 + dur);
          src.connect(flt);
          flt.connect(g);
          g.connect(audioMaster);
          src.start(t0, Math.random() * 0.08, dur + 0.01);
        };

        /* 1) 晴空汽水: Ramune bubble pop, glass marble clink & sunlit fizz */
        if (th === 'sky-day') {
          if (k === 'theme') {
            tone('sine', 1046.5, 1080, 0.14, 0.048, 0);
            tone('sine', 1318.5, 1340, 0.15, 0.042, 0.055);
            tone('sine', 1568, 1620, 0.18, 0.046, 0.11);
            noise(0.09, 0.018, 0.06, 'highpass', 4800, 7200, 0.8);
          } else if (k === 'tab') {
            /* Glass marble double clink */
            tone('sine', 1760, 1740, 0.075, 0.04, 0);
            tone('sine', 2637, 2610, 0.065, 0.022, 0.016);
            noise(0.022, 0.012, 0, 'highpass', 5200, 6400, 1.2);
          } else if (k === 'main') {
            tone('sine', 784, 1568, 0.075, 0.052, 0);
            tone('sine', 1568, 1568, 0.13, 0.036, 0.045);
            noise(0.04, 0.016, 0.02, 'highpass', 5400, 6800, 1.0);
          } else {
            /* Effervescent bubble pop */
            const base = k === 'toggle' ? 640 : 540;
            tone('sine', base, base * 2.05, 0.052, 0.046, 0);
            noise(0.018, 0.012, 0.008, 'highpass', 5000, 6600, 1.0);
          }
          return;
        }

        /* 2) 宣纸茶寮: Bamboo/teacup tap, Xuan-paper brush & Guzheng pentatonic pluck */
        if (th === 'paper-day') {
          if (k === 'theme') {
            tone('triangle', 587.3, 585, 0.22, 0.052, 0, 2200);
            tone('sine', 1174.6, 1174.6, 0.14, 0.018, 0);
            tone('triangle', 659.3, 657, 0.22, 0.046, 0.065, 2200);
            tone('triangle', 880, 878, 0.28, 0.052, 0.13, 2400);
          } else if (k === 'tab') {
            /* Whisper-soft Xuan paper page brush + subtle wood tap */
            noise(0.072, 0.03, 0, 'bandpass', 920, 2600, 1.4);
            tone('triangle', 360, 240, 0.042, 0.034, 0.012, 1600);
          } else if (k === 'main') {
            /* Warm Guqin/Guzheng harmonic pluck */
            tone('triangle', 587.3, 584, 0.19, 0.055, 0, 2100);
            tone('sine', 1174.6, 1170, 0.12, 0.02, 0);
            noise(0.014, 0.016, 0, 'bandpass', 1800, 1200, 2.2);
          } else {
            /* Hollow bamboo woodblock / porcelain lid tap */
            const f = k === 'toggle' ? 440 : 370;
            tone('triangle', f, f * 0.68, 0.044, 0.052, 0, 1500);
            noise(0.016, 0.022, 0, 'bandpass', 1350, 950, 2.6);
          }
          return;
        }

        /* 3) 潮玩波普: Arcade micro-switch, retro coin blip & comic synth pop */
        if (th === 'pop-day') {
          if (k === 'theme') {
            tone('square', 523.3, 523.3, 0.055, 0.028, 0, 2600);
            tone('square', 659.3, 659.3, 0.055, 0.028, 0.036, 2600);
            tone('square', 784, 784, 0.06, 0.028, 0.072, 2800);
            tone('square', 1046.5, 1046.5, 0.11, 0.032, 0.108, 3000);
          } else if (k === 'toggle') {
            /* Retro 2-step power-up coin blip */
            tone('square', 987.8, 987.8, 0.034, 0.026, 0, 2800);
            tone('square', 1318.5, 1318.5, 0.068, 0.028, 0.032, 2800);
          } else if (k === 'tab') {
            tone('triangle', 440, 880, 0.052, 0.044, 0, 2600);
            noise(0.01, 0.018, 0, 'highpass', 2800, 3400, 1.2);
          } else if (k === 'main') {
            tone('square', 523.3, 523.3, 0.048, 0.03, 0, 2400);
            tone('square', 784, 784, 0.088, 0.032, 0.038, 2800);
          } else {
            /* Snappy arcade micro-switch click */
            tone('square', 720, 300, 0.028, 0.026, 0, 2400);
            noise(0.009, 0.02, 0, 'highpass', 2600, 3600, 1.4);
          }
          return;
        }

        /* 4) 极夜星图: Crystalline celesta ice-bells & observatory sonar ping */
        if (th === 'star-night') {
          if (k === 'theme') {
            tone('sine', 740, 740, 0.24, 0.042, 0);
            tone('sine', 1108.7, 1108.7, 0.26, 0.038, 0.06);
            tone('sine', 1661.2, 1661.2, 0.3, 0.032, 0.125);
            tone('sine', 2217.5, 2217.5, 0.2, 0.014, 0.13);
          } else if (k === 'tab') {
            /* Observatory telemetry radar ping + faint echo */
            tone('sine', 987.8, 987.8, 0.12, 0.038, 0);
            tone('sine', 1480, 1480, 0.11, 0.02, 0.052);
          } else if (k === 'main') {
            tone('sine', 740, 740, 0.16, 0.044, 0);
            tone('sine', 1108.7, 1108.7, 0.19, 0.034, 0.032);
          } else {
            const f = k === 'toggle' ? 1480 : 1318.5;
            tone('sine', f, f, 0.105, 0.034, 0);
            tone('sine', f * 2, f * 2, 0.07, 0.012, 0.008);
          }
          return;
        }

        /* 5) 黑漆绯金: Lacquer box click, folding-fan flick & bronze rin temple bell */
        if (th === 'lacquer-night') {
          if (k === 'theme') {
            /* Authentic bronze rin bell partials (1 : 2.756 : 5.404) */
            tone('sine', 396, 395, 0.38, 0.052, 0);
            tone('sine', 1091.4, 1090, 0.24, 0.022, 0.003);
            tone('sine', 2140, 2138, 0.14, 0.01, 0.004);
            noise(0.015, 0.016, 0, 'bandpass', 1500, 900, 2.2);
          } else if (k === 'tab') {
            /* Silk folding fan flick + bamboo rib snap */
            noise(0.068, 0.028, 0, 'bandpass', 650, 1950, 1.6);
            tone('triangle', 290, 175, 0.045, 0.038, 0.008, 1200);
          } else if (k === 'main') {
            tone('sine', 440, 439, 0.26, 0.048, 0);
            tone('sine', 1212.6, 1211, 0.16, 0.018, 0.003);
          } else {
            /* Dampened urushi lacquer wood-box click */
            const f = k === 'toggle' ? 285 : 245;
            tone('triangle', f, f * 0.62, 0.048, 0.052, 0, 1100);
            noise(0.014, 0.018, 0, 'bandpass', 920, 620, 2.4);
          }
          return;
        }

        /* 6) 午夜黑胶: Hi-Fi toggle clunk, rotary detent & vinyl needle drop warm chord */
        if (k === 'theme') {
          /* Vinyl crackle dust + warm low-passed Rhodes jazz chord (Amaj7) */
          noise(0.042, 0.024, 0, 'bandpass', 2400, 1400, 1.5);
          tone('triangle', 220, 220, 0.32, 0.042, 0.022, 1150);
          tone('triangle', 277.2, 277.2, 0.3, 0.032, 0.034, 1150);
          tone('triangle', 329.6, 329.6, 0.3, 0.03, 0.048, 1150);
          tone('sine', 415.3, 415.3, 0.28, 0.022, 0.062, 1200);
        } else if (k === 'toggle') {
          /* Dual-stage rotary amplifier detent click */
          noise(0.007, 0.032, 0, 'highpass', 2800, 3400, 1.2);
          tone('triangle', 168, 72, 0.032, 0.054, 0, 900);
          noise(0.006, 0.022, 0.015, 'highpass', 3200, 3800, 1.4);
        } else if (k === 'tab') {
          /* Analog cassette transport engage thunk + latch */
          tone('triangle', 136, 62, 0.055, 0.06, 0, 750);
          noise(0.014, 0.024, 0.012, 'bandpass', 1800, 1100, 2.0);
        } else if (k === 'main') {
          tone('triangle', 220, 218, 0.16, 0.046, 0, 1100);
          tone('triangle', 329.6, 328, 0.18, 0.034, 0.026, 1150);
          noise(0.008, 0.022, 0, 'highpass', 2900, 3500, 1.2);
        } else {
          /* Heavy Hi-Fi aluminum switch mechanical clunk */
          noise(0.007, 0.03, 0, 'highpass', 3100, 3800, 1.2);
          tone('triangle', 155, 58, 0.038, 0.058, 0, 820);
        }
      };
      if (audioCtx.state === 'suspended')
        audioCtx
          .resume()
          .then(emit)
          .catch(() => {});
      else emit();
    } catch {
      // Audio support is optional and must never block navigation.
    }
  }

  window.toggleSfx = function () {
    sfxEnabled = !sfxEnabled;
    try {
      localStorage.setItem('ap2a_sfx', sfxEnabled ? '1' : '0');
    } catch {
      // Keep the preference for this tab when storage is unavailable.
    }
    syncSfxUi();
    if (sfxEnabled) playThemeSfx(document.documentElement.dataset.theme, 'theme');
  };

  window.consoleAudio = { play: playThemeSfx };
  syncSfxUi();
})();
