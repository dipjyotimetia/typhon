import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import { CONTRACT_VERSION, SDK_VERSION } from "../src/version.js";

describe("versions", () => {
  it("SDK_VERSION matches package.json", () => {
    const pkg = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8")) as { version: string };
    expect(SDK_VERSION).toBe(pkg.version);
  });

  it("CONTRACT_VERSION matches contracts/VERSION", () => {
    const v = readFileSync(new URL("../../../contracts/VERSION", import.meta.url), "utf8").trim();
    expect(CONTRACT_VERSION).toBe(v);
  });
});
