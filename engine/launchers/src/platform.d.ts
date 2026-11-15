// The web platform APIs these launchers use, which Node and other runtimes have.
// Declared here, as narrowly as they're used, rather than taking in the DOM or
// any host's types. Only this package's own compile sees this file: a host
// that imports the package checks the same code against its real types.

interface Headers {
  get(name: string): string | null;
  forEach(callback: (value: string, key: string) => void): void;
}

interface Response {
  readonly status: number;
  readonly headers: Headers;
  text(): Promise<string>;
}

interface RequestInit {
  method?: string;
  headers?: Record<string, string>;
  body?: string;
  signal?: AbortSignal;
}

interface AbortSignal {
  readonly aborted: boolean;
}

declare var AbortSignal: {
  timeout(milliseconds: number): AbortSignal;
};

declare function fetch(url: string, init?: RequestInit): Promise<Response>;

interface URLSearchParams {
  forEach(callback: (value: string, key: string) => void): void;
  toString(): string;
}

declare class URL {
  constructor(url: string, base?: string);
  readonly host: string;
  readonly pathname: string;
  readonly search: string;
  readonly searchParams: URLSearchParams;
}

interface CryptoKey {}

interface SubtleCrypto {
  digest(algorithm: string, data: Uint8Array): Promise<ArrayBuffer>;
  importKey(
    format: "raw",
    key: Uint8Array,
    algorithm: { name: "HMAC"; hash: string },
    extractable: boolean,
    usages: string[],
  ): Promise<CryptoKey>;
  sign(algorithm: string, key: CryptoKey, data: Uint8Array): Promise<ArrayBuffer>;
}

declare var crypto: {
  readonly subtle: SubtleCrypto;
  getRandomValues<T extends Uint8Array>(array: T): T;
};

declare class TextEncoder {
  encode(input: string): Uint8Array<ArrayBuffer>;
}

declare class TextDecoder {
  constructor(label?: string, options?: { fatal?: boolean; ignoreBOM?: boolean });
  decode(input: Uint8Array): string;
}

declare function atob(data: string): string;
declare function setTimeout(callback: () => void, ms: number): unknown;
