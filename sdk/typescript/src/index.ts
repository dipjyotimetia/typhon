/**
 * Typhon SDK for TypeScript and JavaScript (Node.js).
 *
 * - `typhon-sdk/client`: submit, watch and cancel runs on a multi-run
 *   controller (`typhon controller serve`).
 * - `typhon-sdk/adapter`: write a sidecar adapter for any protocol the
 *   engine does not run itself (typhon.adapter.v1).
 * - `typhon-sdk/proto`: the generated code of every v1 contract.
 *
 * @packageDocumentation
 */
export * from "./adapter/index.js";
export * from "./client/index.js";
export { CONTRACT_VERSION, SDK_VERSION } from "./version.js";
