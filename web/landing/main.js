import * as THREE from "three";

const canvas = document.getElementById("scene");
const prefersReducedMotion = window.matchMedia(
  "(prefers-reduced-motion: reduce)"
).matches;

const UP_COLOR = 0x8fe0a8;
const DOWN_COLOR = 0xe08a7a;
const ACCENT_COLOR = 0x7fc6d9;

const scene = new THREE.Scene();
scene.fog = new THREE.FogExp2(0x0c1016, 0.028);

const camera = new THREE.PerspectiveCamera(
  42,
  window.innerWidth / window.innerHeight,
  0.1,
  200
);
camera.position.set(0, 4.2, 15);

const renderer = new THREE.WebGLRenderer({
  canvas,
  antialias: true,
  alpha: true,
  preserveDrawingBuffer: true,
});
renderer.setPixelRatio(Math.min(window.devicePixelRatio, 2));
renderer.setSize(window.innerWidth, window.innerHeight);

scene.add(new THREE.AmbientLight(0x8899aa, 0.6));
const key = new THREE.DirectionalLight(0xffffff, 1.1);
key.position.set(6, 10, 8);
scene.add(key);
const rim = new THREE.PointLight(ACCENT_COLOR, 1.4, 40);
rim.position.set(-8, 3, -6);
scene.add(rim);

/* ---------- Candlestick field ---------- */

const ROWS = 7;
const COLS = 22;
const SPACING = 1.05;
const candleGroup = new THREE.Group();
const candles = [];

const bodyGeo = new THREE.BoxGeometry(0.55, 1, 0.55);
const wickGeo = new THREE.CylinderGeometry(0.05, 0.05, 1, 6);

function makeMaterial(color) {
  return new THREE.MeshStandardMaterial({
    color,
    roughness: 0.45,
    metalness: 0.15,
    emissive: color,
    emissiveIntensity: 0.08,
  });
}

const upMat = makeMaterial(UP_COLOR);
const downMat = makeMaterial(DOWN_COLOR);

for (let r = 0; r < ROWS; r++) {
  for (let c = 0; c < COLS; c++) {
    const isUp = Math.random() > 0.46;
    const bodyHeight = 0.4 + Math.random() * 1.6;
    const wickHeight = bodyHeight + 0.3 + Math.random() * 0.6;

    const body = new THREE.Mesh(bodyGeo, isUp ? upMat : downMat);
    const wick = new THREE.Mesh(wickGeo, isUp ? upMat : downMat);

    const x = (c - COLS / 2) * SPACING;
    const z = (r - ROWS / 2) * SPACING * 1.3;

    body.scale.y = bodyHeight;
    wick.scale.y = wickHeight;
    body.position.set(x, bodyHeight / 2, z);
    wick.position.set(x, wickHeight / 2, z);

    const holder = new THREE.Group();
    holder.add(body, wick);
    holder.userData = {
      baseY: 0,
      phase: Math.random() * Math.PI * 2,
      speed: 0.4 + Math.random() * 0.5,
      amp: 0.05 + Math.random() * 0.08,
    };
    candleGroup.add(holder);
    candles.push(holder);
  }
}

candleGroup.position.y = -2.4;
candleGroup.rotation.x = -0.12;
scene.add(candleGroup);

/* ---------- Trade particles streaming through the grid ---------- */

const PARTICLE_COUNT = 420;
const positions = new Float32Array(PARTICLE_COUNT * 3);
const speeds = new Float32Array(PARTICLE_COUNT);
const spanX = COLS * SPACING;
const spanZ = ROWS * SPACING * 1.3;

for (let i = 0; i < PARTICLE_COUNT; i++) {
  positions[i * 3] = (Math.random() - 0.5) * spanX * 1.3;
  positions[i * 3 + 1] = -2.4 + Math.random() * 4.5;
  positions[i * 3 + 2] = (Math.random() - 0.5) * spanZ * 1.4;
  speeds[i] = 0.006 + Math.random() * 0.012;
}

const particleGeo = new THREE.BufferGeometry();
particleGeo.setAttribute("position", new THREE.BufferAttribute(positions, 3));
const particleMat = new THREE.PointsMaterial({
  color: ACCENT_COLOR,
  size: 0.07,
  transparent: true,
  opacity: 0.75,
  depthWrite: false,
});
const particles = new THREE.Points(particleGeo, particleMat);
scene.add(particles);

/* ---------- Resize ---------- */

const STACKED_WIDTH = 960; // same breakpoint as the hero in style.css
const FADED = 0.1; // candle opacity behind the sections
const hero = document.querySelector(".hero");

// Moves the field out from behind the hero text: to the right of it on wide
// screens, to the foot of the screen on narrow ones, where the copy is full width.
function handleResize() {
  const w = window.innerWidth;
  const h = window.innerHeight;
  const stacked = w <= STACKED_WIDTH;
  camera.aspect = w / h;
  camera.setViewOffset(w, h, stacked ? 0 : -w * 0.24, stacked ? -h * 0.3 : -h * 0.06, w, h);
  renderer.setSize(w, h);
  fadeScene();
  if (prefersReducedMotion) {
    renderStaticFrame();
  }
}
window.addEventListener("resize", handleResize);

function fadeScene() {
  // Sooner on narrow screens, where the next section scrolls straight over the candles.
  const fadeOver = hero.offsetHeight * (window.innerWidth <= STACKED_WIDTH ? 0.3 : 0.6);
  const gone = Math.min(1, window.scrollY / fadeOver);
  canvas.style.setProperty("--scene-fade", String(1 - gone * (1 - FADED)));
}
window.addEventListener("scroll", fadeScene, { passive: true });

/* ---------- Animation loop ---------- */

const clock = new THREE.Clock();
let running = true;

document.addEventListener("visibilitychange", () => {
  running = !document.hidden;
});

function renderStaticFrame() {
  camera.position.set(2.5, 3.2, 14);
  camera.lookAt(0, -1, 0);
  renderer.render(scene, camera);
}

function animate() {
  if (!running) {
    requestAnimationFrame(animate);
    return;
  }

  const t = clock.getElapsedTime();

  for (const holder of candles) {
    const { phase, speed, amp } = holder.userData;
    holder.position.y = Math.sin(t * speed + phase) * amp;
  }

  const posAttr = particleGeo.getAttribute("position");
  for (let i = 0; i < PARTICLE_COUNT; i++) {
    const idx = i * 3;
    posAttr.array[idx + 1] += speeds[i];
    if (posAttr.array[idx + 1] > 2.4) {
      posAttr.array[idx + 1] = -2.6;
    }
  }
  posAttr.needsUpdate = true;

  const angle = t * 0.16;
  camera.position.x = Math.sin(angle) * 15;
  camera.position.z = Math.cos(angle) * 15;
  camera.position.y = 4.2 + Math.sin(t * 0.1) * 0.6;
  camera.lookAt(0, -1, 0);

  renderer.render(scene, camera);
  requestAnimationFrame(animate);
}

handleResize();
if (!prefersReducedMotion) {
  animate();
}
