// The engine's own cryptography, against published vectors and against Node's.

import assert from "node:assert/strict";
import {
  createCipheriv,
  createHash,
  createHmac,
  generateKeyPairSync,
  hkdfSync,
  randomBytes,
  sign,
} from "node:crypto";
import { test } from "node:test";
import {
  aesGcmDecrypt,
  aesGcmEncrypt,
  ed25519Verify,
  hkdfSha256,
  hmacSha256,
  sha512,
} from "../../core/src/crypto.ts";

const hex = (bytes: Uint8Array) => Buffer.from(bytes).toString("hex");
const bytes = (text: string) => new Uint8Array(Buffer.from(text, "hex"));
const LENGTHS = [0, 1, 15, 16, 17, 55, 56, 63, 64, 111, 112, 127, 128, 129, 1000];

test("SHA-512 and HMAC-SHA256 give the published answers, and Node's", () => {
  assert.equal(
    hex(sha512(new TextEncoder().encode("abc"))),
    "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a" +
      "2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f",
  );
  assert.equal(
    hex(hmacSha256("Jefe", "what do ya want for nothing?")),
    "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843",
  );
  for (const length of LENGTHS) {
    const data = randomBytes(length);
    const key = randomBytes(length % 130);
    assert.equal(hex(sha512(data)), createHash("sha512").update(data).digest("hex"));
    assert.equal(hex(hmacSha256(key, data)), createHmac("sha256", key).update(data).digest("hex"));
  }
  assert.equal(
    hex(hkdfSha256("secret", "salt", "info", 32)),
    Buffer.from(hkdfSync("sha256", "secret", "salt", "info", 32)).toString("hex"),
  );
});

test("AES-256-GCM gives the published answer, and Node's, and refuses tampering", () => {
  // Test case 16 of the GCM specification.
  const key = bytes("feffe9928665731c6d6a8f9467308308feffe9928665731c6d6a8f9467308308");
  const nonce = bytes("cafebabefacedbaddecaf888");
  const plaintext = bytes(
    "d9313225f88406e5a55909c5aff5269a86a7a9531534f7da2e4c303d8a318a72" +
      "1c3c0c95956809532fcf0e2449a6b525b16aedf5aa0de657ba637b39",
  );
  const aad = bytes("feedfacedeadbeeffeedfacedeadbeefabaddad2");
  const sealed = aesGcmEncrypt(key, nonce, plaintext, aad);
  assert.equal(
    hex(sealed),
    "522dc1f099567d07f47f37a32a84427d643a8cdcbfe5c0c97598a2bd2555d1aa" +
      "8cb08e48590dbb3da7b08b1056828838c5f61e6393ba7a0abcc9f662" +
      "76fc6ece0f4e1768cddf8853bb2d551b",
  );
  assert.deepEqual(aesGcmDecrypt(key, nonce, sealed, aad), plaintext);

  for (const length of LENGTHS) {
    const key = randomBytes(32);
    const nonce = randomBytes(12);
    const data = randomBytes(length);
    const aad = randomBytes(length % 40);
    const cipher = createCipheriv("aes-256-gcm", key, nonce);
    cipher.setAAD(aad);
    const expected = Buffer.concat([cipher.update(data), cipher.final(), cipher.getAuthTag()]);
    const sealed = aesGcmEncrypt(key, nonce, data, aad);
    assert.equal(hex(sealed), expected.toString("hex"));
    assert.equal(hex(aesGcmDecrypt(key, nonce, sealed, aad)!), data.toString("hex"));
    for (const index of [0, sealed.length - 1]) {
      const tampered = Uint8Array.from(sealed);
      tampered[index]! ^= 1;
      assert.equal(aesGcmDecrypt(key, nonce, tampered, aad), null);
    }
    assert.equal(aesGcmDecrypt(key, nonce, sealed, new Uint8Array([1])), null);
  }
});

test("Ed25519 accepts the published signatures, and Node's, and nothing altered", () => {
  // Tests 1 and 2 of RFC 8032.
  const vectors = [
    [
      "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a",
      "",
      "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b",
    ],
    [
      "3d4017c3e843895a92b70aa74d1b7ebc9c982ccf2ec4968cc0cd55f12af4660c",
      "72",
      "92a009a9f0d4cab8720e820b5f642540a2b27b5416503f8fb3762223ebdb69da085ac1e43e15996e458f3613d0f11d8c387b2eaeb4302aeeb00d291612bb0c00",
    ],
  ];
  for (const [key, message, signature] of vectors) {
    assert.ok(ed25519Verify(bytes(key!), bytes(message!), bytes(signature!)));
  }

  for (const length of LENGTHS) {
    const { publicKey, privateKey } = generateKeyPairSync("ed25519");
    const raw = new Uint8Array(publicKey.export({ format: "der", type: "spki" }).subarray(12));
    const message = randomBytes(length);
    const signature = new Uint8Array(sign(null, message, privateKey));
    assert.ok(ed25519Verify(raw, message, signature));
    for (const index of [0, 31, 32, 63]) {
      const altered = Uint8Array.from(signature);
      altered[index]! ^= 1;
      assert.ok(!ed25519Verify(raw, message, altered));
    }
    if (length > 0) {
      const altered = Uint8Array.from(message);
      altered[0]! ^= 1;
      assert.ok(!ed25519Verify(raw, altered, signature));
    }
    const other = generateKeyPairSync("ed25519").publicKey;
    const otherRaw = new Uint8Array(other.export({ format: "der", type: "spki" }).subarray(12));
    assert.ok(!ed25519Verify(otherRaw, message, signature));
  }
});
