/**
 * The echo adapter, the reference sidecar the conformance host certifies,
 * written with typhon-sdk. Kind "echo" answers OK with the payload in its
 * captures, base64-encoded; the payload "slow" takes 5 seconds unless the
 * host cancels it first.
 *
 *   npm run build && node dist-examples/echo-adapter.js -socket /tmp/echo.sock
 *
 * A plan uses it as:
 *
 *   adapters:
 *     echo:
 *       sidecar: {socket: /tmp/echo.sock}
 *       kinds: [echo]
 */
import { setTimeout as sleep } from "node:timers/promises";
import { AdapterBuilder, encodeJson, serve } from "typhon-sdk/adapter";

const adapter = new AdapterBuilder("typhon-echo-ts")
  .kind(
    "echo",
    async (op, ctx) => {
      if (new TextDecoder().decode(op.payload) === "slow") {
        await sleep(1000, undefined, { signal: ctx.signal });
      }
      return {
        capturesJson: encodeJson({ echo: Buffer.from(op.payload).toString("base64") }),
        bytesSent: BigInt(op.payload.length),
        bytesReceived: BigInt(op.payload.length),
      };
    },
    { schema: { type: "object" } },
  )
  .build();

await serve(adapter);
