// The cryptography the engine needs, written out here because an operation can't
// await and the web platform's crypto is async. HMAC and HKDF over SHA-256,
// AES-256-GCM for secrets at rest, and Ed25519 verification for Studio's tokens.
//
// None of this is constant-time: JavaScript gives no way to make it so. That's
// acceptable for what it's used for. AES only ever runs on the engine's own data,
// when a secret is written or read, and Ed25519 verification handles nothing
// secret. Each is checked against Node's implementation in the tests.

import { sha256Bytes, utf8 } from "./hash.ts";

export function concat(...parts: Uint8Array[]): Uint8Array {
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.length;
  }
  return out;
}

const bytesOf = (value: Uint8Array | string) =>
  typeof value === "string" ? utf8(value) : value;

export function hmacSha256(key: Uint8Array | string, data: Uint8Array | string): Uint8Array {
  let k = bytesOf(key);
  if (k.length > 64) k = sha256Bytes(k);
  const inner = new Uint8Array(64).fill(0x36);
  const outer = new Uint8Array(64).fill(0x5c);
  for (let i = 0; i < k.length; i++) {
    inner[i]! ^= k[i]!;
    outer[i]! ^= k[i]!;
  }
  return sha256Bytes(concat(outer, sha256Bytes(concat(inner, bytesOf(data)))));
}

// RFC 5869, for outputs of one hash block or less.
export function hkdfSha256(
  ikm: Uint8Array | string,
  salt: string,
  info: string,
  length: number,
): Uint8Array {
  const prk = hmacSha256(salt, ikm);
  return hmacSha256(prk, concat(utf8(info), new Uint8Array([1]))).slice(0, length);
}

// Compares without stopping at the first difference.
export function equalBytes(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a[i]! ^ b[i]!;
  return diff === 0;
}

// AES-256 (FIPS 197)

const SBOX = new Uint8Array(256);
{
  // The S-box from its definition: the multiplicative inverse in GF(2^8),
  // then an affine transform.
  let p = 1;
  let q = 1;
  do {
    p = p ^ ((p << 1) & 0xff) ^ (p & 0x80 ? 0x1b : 0);
    q ^= q << 1;
    q ^= q << 2;
    q ^= q << 4;
    q &= 0xff;
    if (q & 0x80) q ^= 0x09;
    const rot = (x: number, n: number) => ((x << n) | (x >> (8 - n))) & 0xff;
    SBOX[p] = q ^ rot(q, 1) ^ rot(q, 2) ^ rot(q, 3) ^ rot(q, 4) ^ 0x63;
  } while (p !== 1);
  SBOX[0] = 0x63;
}

const xtime = (x: number) => ((x << 1) ^ (x & 0x80 ? 0x1b : 0)) & 0xff;

function expandKey(key: Uint8Array): Uint8Array {
  if (key.length !== 32) throw new Error("AES-256 needs a 32-byte key");
  const w = new Uint8Array(240);
  w.set(key);
  let rcon = 1;
  for (let i = 32; i < 240; i += 4) {
    let t0 = w[i - 4]!;
    let t1 = w[i - 3]!;
    let t2 = w[i - 2]!;
    let t3 = w[i - 1]!;
    if (i % 32 === 0) {
      [t0, t1, t2, t3] = [SBOX[t1]! ^ rcon, SBOX[t2]!, SBOX[t3]!, SBOX[t0]!];
      rcon = xtime(rcon);
    } else if (i % 32 === 16) {
      [t0, t1, t2, t3] = [SBOX[t0]!, SBOX[t1]!, SBOX[t2]!, SBOX[t3]!];
    }
    w[i] = w[i - 32]! ^ t0;
    w[i + 1] = w[i - 31]! ^ t1;
    w[i + 2] = w[i - 30]! ^ t2;
    w[i + 3] = w[i - 29]! ^ t3;
  }
  return w;
}

function encryptBlock(w: Uint8Array, input: Uint8Array): Uint8Array {
  const s = Uint8Array.from(input.subarray(0, 16));
  for (let i = 0; i < 16; i++) s[i]! ^= w[i]!;
  for (let round = 1; round <= 14; round++) {
    for (let i = 0; i < 16; i++) s[i] = SBOX[s[i]!]!;
    // ShiftRows: row r of the column-major state moves left by r.
    const t = s.slice();
    for (let c = 0; c < 4; c++) {
      for (let r = 1; r < 4; r++) s[c * 4 + r] = t[((c + r) % 4) * 4 + r]!;
    }
    if (round < 14) {
      for (let c = 0; c < 4; c++) {
        const [a0, a1, a2, a3] = [s[c * 4]!, s[c * 4 + 1]!, s[c * 4 + 2]!, s[c * 4 + 3]!];
        const all = a0 ^ a1 ^ a2 ^ a3;
        s[c * 4] = a0 ^ all ^ xtime(a0 ^ a1);
        s[c * 4 + 1] = a1 ^ all ^ xtime(a1 ^ a2);
        s[c * 4 + 2] = a2 ^ all ^ xtime(a2 ^ a3);
        s[c * 4 + 3] = a3 ^ all ^ xtime(a3 ^ a0);
      }
    }
    for (let i = 0; i < 16; i++) s[i]! ^= w[round * 16 + i]!;
  }
  return s;
}

// GCM (NIST SP 800-38D), with a 96-bit nonce and a 128-bit tag.

const toBig = (bytes: Uint8Array) =>
  bytes.reduce((n, b) => (n << 8n) | BigInt(b), 0n);

function fromBig(value: bigint, length: number): Uint8Array {
  const out = new Uint8Array(length);
  for (let i = length - 1; i >= 0; i--) {
    out[i] = Number(value & 0xffn);
    value >>= 8n;
  }
  return out;
}

const GHASH_R = 0xe1n << 120n;

function gmul(x: bigint, y: bigint): bigint {
  let z = 0n;
  let v = y;
  for (let i = 127n; i >= 0n; i--) {
    if ((x >> i) & 1n) z ^= v;
    v = v & 1n ? (v >> 1n) ^ GHASH_R : v >> 1n;
  }
  return z;
}

function ghash(h: bigint, aad: Uint8Array, ciphertext: Uint8Array): bigint {
  let y = 0n;
  const absorb = (data: Uint8Array) => {
    for (let i = 0; i < data.length; i += 16) {
      const block = new Uint8Array(16);
      block.set(data.subarray(i, i + 16));
      y = gmul(y ^ toBig(block), h);
    }
  };
  absorb(aad);
  absorb(ciphertext);
  const lengths = (BigInt(aad.length * 8) << 64n) | BigInt(ciphertext.length * 8);
  return gmul(y ^ lengths, h);
}

function gctr(w: Uint8Array, counter: Uint8Array, data: Uint8Array): Uint8Array {
  const out = new Uint8Array(data.length);
  const block = counter.slice();
  const view = new DataView(block.buffer);
  for (let i = 0; i < data.length; i += 16) {
    const stream = encryptBlock(w, block);
    for (let j = 0; j < 16 && i + j < data.length; j++) out[i + j] = data[i + j]! ^ stream[j]!;
    view.setUint32(12, (view.getUint32(12) + 1) >>> 0);
  }
  return out;
}

function gcm(key: Uint8Array, nonce: Uint8Array) {
  if (nonce.length !== 12) throw new Error("GCM needs a 12-byte nonce");
  const w = expandKey(key);
  const h = toBig(encryptBlock(w, new Uint8Array(16)));
  const j0 = concat(nonce, new Uint8Array([0, 0, 0, 1]));
  const first = concat(nonce, new Uint8Array([0, 0, 0, 2]));
  const tag = (aad: Uint8Array, ciphertext: Uint8Array) =>
    gctr(w, j0, fromBig(ghash(h, aad, ciphertext), 16));
  return { w, first, tag };
}

// The ciphertext with its 16-byte tag appended.
export function aesGcmEncrypt(
  key: Uint8Array,
  nonce: Uint8Array,
  plaintext: Uint8Array,
  aad: Uint8Array,
): Uint8Array {
  const { w, first, tag } = gcm(key, nonce);
  const ciphertext = gctr(w, first, plaintext);
  return concat(ciphertext, tag(aad, ciphertext));
}

// Null if it doesn't authenticate.
export function aesGcmDecrypt(
  key: Uint8Array,
  nonce: Uint8Array,
  sealed: Uint8Array,
  aad: Uint8Array,
): Uint8Array | null {
  if (sealed.length < 16) return null;
  const { w, first, tag } = gcm(key, nonce);
  const ciphertext = sealed.subarray(0, sealed.length - 16);
  if (!equalBytes(tag(aad, ciphertext), sealed.subarray(sealed.length - 16))) return null;
  return gctr(w, first, ciphertext);
}

// SHA-512 (FIPS 180-4), for Ed25519. BigInt is slow, but only short messages are
// hashed, once per token.

const MASK64 = (1n << 64n) - 1n;
const K512: bigint[] = [];
const H512: bigint[] = [];
{
  // The first 64 bits of the fractional parts of the cube (and square) roots of
  // the first primes, found exactly with integer roots.
  const root = (n: bigint, k: bigint) => {
    let x = 1n << ((BigInt(n.toString(2).length) + k - 1n) / k);
    for (;;) {
      const y = ((k - 1n) * x + n / x ** (k - 1n)) / k;
      if (y >= x) return x;
      x = y;
    }
  };
  const primes: bigint[] = [];
  for (let n = 2n; primes.length < 80; n++) {
    if (primes.every((p) => n % p !== 0n)) primes.push(n);
  }
  for (const [i, p] of primes.entries()) {
    K512.push(root(p << 192n, 3n) & MASK64);
    if (i < 8) H512.push(root(p << 128n, 2n) & MASK64);
  }
}

const rotr64 = (x: bigint, n: bigint) => ((x >> n) | (x << (64n - n))) & MASK64;

export function sha512(input: Uint8Array): Uint8Array {
  const length = ((input.length + 17 + 127) >> 7) << 7;
  const data = new Uint8Array(length);
  data.set(input);
  data[input.length] = 0x80;
  data.set(fromBig(BigInt(input.length) * 8n, 16), length - 16);
  const h = H512.slice();
  const w: bigint[] = new Array(80);
  for (let offset = 0; offset < length; offset += 128) {
    for (let i = 0; i < 16; i++) w[i] = toBig(data.subarray(offset + i * 8, offset + i * 8 + 8));
    for (let i = 16; i < 80; i++) {
      const a = w[i - 15]!;
      const b = w[i - 2]!;
      const s0 = rotr64(a, 1n) ^ rotr64(a, 8n) ^ (a >> 7n);
      const s1 = rotr64(b, 19n) ^ rotr64(b, 61n) ^ (b >> 6n);
      w[i] = (w[i - 16]! + s0 + w[i - 7]! + s1) & MASK64;
    }
    let [a, b, c, d, e, f, g, hh] = h as [
      bigint, bigint, bigint, bigint, bigint, bigint, bigint, bigint,
    ];
    for (let i = 0; i < 80; i++) {
      const s1 = rotr64(e, 14n) ^ rotr64(e, 18n) ^ rotr64(e, 41n);
      const ch = (e & f) ^ (~e & MASK64 & g);
      const t1 = (hh + s1 + ch + K512[i]! + w[i]!) & MASK64;
      const s0 = rotr64(a, 28n) ^ rotr64(a, 34n) ^ rotr64(a, 39n);
      const maj = (a & b) ^ (a & c) ^ (b & c);
      const t2 = (s0 + maj) & MASK64;
      hh = g;
      g = f;
      f = e;
      e = (d + t1) & MASK64;
      d = c;
      c = b;
      b = a;
      a = (t1 + t2) & MASK64;
    }
    for (const [i, v] of [a, b, c, d, e, f, g, hh].entries()) h[i] = (h[i]! + v) & MASK64;
  }
  return concat(...h.map((v) => fromBig(v, 8)));
}

// Ed25519 verification (RFC 8032), in extended coordinates.

const P = 2n ** 255n - 19n;
const L = 2n ** 252n + 27742317777372353535851937790883648493n;
const mod = (a: bigint, m = P) => ((a % m) + m) % m;

function pow(base: bigint, exponent: bigint): bigint {
  let result = 1n;
  base = mod(base);
  while (exponent > 0n) {
    if (exponent & 1n) result = (result * base) % P;
    base = (base * base) % P;
    exponent >>= 1n;
  }
  return result;
}

const inv = (a: bigint) => pow(a, P - 2n);
const D = mod(-121665n * inv(121666n));
const D2 = mod(2n * D);
const SQRT_M1 = pow(2n, (P - 1n) / 4n);

type Point = [bigint, bigint, bigint, bigint];

const BASE: Point = (() => {
  const x = 15112221349535400772501151409588531511454012693041857206046113283949847762202n;
  const y = 46316835694926478169428394003475163141307993866256225615783033603165251855960n;
  return [x, y, 1n, mod(x * y)];
})();

function add([x1, y1, z1, t1]: Point, [x2, y2, z2, t2]: Point): Point {
  const a = mod((y1 - x1) * (y2 - x2));
  const b = mod((y1 + x1) * (y2 + x2));
  const c = mod(t1 * D2 * t2);
  const d = mod(z1 * 2n * z2);
  const e = b - a;
  const f = d - c;
  const g = d + c;
  const h = b + a;
  return [mod(e * f), mod(g * h), mod(f * g), mod(e * h)];
}

function multiply(point: Point, scalar: bigint): Point {
  let result: Point = [0n, 1n, 1n, 0n];
  let addend = point;
  while (scalar > 0n) {
    if (scalar & 1n) result = add(result, addend);
    addend = add(addend, addend);
    scalar >>= 1n;
  }
  return result;
}

const littleEndian = (bytes: Uint8Array) => toBig(Uint8Array.from(bytes).reverse());

function decodePoint(bytes: Uint8Array): Point | null {
  if (bytes.length !== 32) return null;
  const sign = bytes[31]! >> 7;
  const y = littleEndian(bytes) & ((1n << 255n) - 1n);
  if (y >= P) return null;
  const u = mod(y * y - 1n);
  const v = mod(D * y * y + 1n);
  let x = mod(u * pow(v, 3n) * pow(u * pow(v, 7n), (P - 5n) / 8n));
  const vx2 = mod(v * x * x);
  if (vx2 === mod(-u)) x = mod(x * SQRT_M1);
  else if (vx2 !== u) return null;
  if (x === 0n && sign === 1) return null;
  if (Number(x & 1n) !== sign) x = P - x;
  return [x, y, 1n, mod(x * y)];
}

export function ed25519Verify(
  publicKey: Uint8Array,
  message: Uint8Array,
  signature: Uint8Array,
): boolean {
  if (signature.length !== 64) return false;
  const a = decodePoint(publicKey);
  const r = decodePoint(signature.subarray(0, 32));
  const s = littleEndian(signature.subarray(32));
  if (!a || !r || s >= L) return false;
  const k = mod(littleEndian(sha512(concat(signature.subarray(0, 32), publicKey, message))), L);
  const [x1, y1, z1] = multiply(BASE, s);
  const [x2, y2, z2] = add(r, multiply(a, k));
  return mod(x1 * z2 - x2 * z1) === 0n && mod(y1 * z2 - y2 * z1) === 0n;
}
