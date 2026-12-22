// Use one clock at the shaped proxy, including for the Rust child process.
// Record only operation classes. Subjects, credentials and bodies stay local.
import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
import { channel } from "node:diagnostics_channel";

/** Observe a matched Watch run without changing frame delivery or SDK behavior. */
export function traceOpening({ gate, port, cleanup, run, readLog }) {
  const frames = [];
  const pending = new Map();
  const subscriptions = new Map();
  let openedWatch = false;
  const accepts = new AsyncLocalStorage();
  let epoch, prior, server;
  // Discover the proxy during warmup. Carry each accept timestamp through its
  // own TLS upgrade, even when simultaneous upgrades finish in reverse order.
  const sockets = channel("net.server.socket");
  const accept = () => accepts.enterWith(performance.now());
  const clear = () => accepts.enterWith(undefined);
  const discover = ({ socket }) => {
    if (server || socket.localPort !== Number(port)) return;
    server = socket.server;
    server.prependListener("connection", accept);
    server.on("connection", clear);
  };
  sockets.subscribe(discover);
  const opened = gate.connectionOpened;
  gate.connectionOpened = function (writer) {
    const id = opened.call(this, writer);
    if (epoch !== undefined) {
      frames.push(
        [id, accepts.getStore() - epoch, "accept"],
        [id, performance.now() - epoch, "tls"],
      );
    }
    return id;
  };
  cleanup.defer(() => {
    gate.connectionOpened = opened;
    sockets.unsubscribe(discover);
    server?.off("connection", accept);
    server?.off("connection", clear);
    accepts.disable();
  });
  const transactions = () =>
    readLog()
      .split("\n")
      .filter((line) => line.includes("platform transaction committed"));
  return {
    cut() {
      prior = new Set(transactions());
    },
    restore(now) {
      epoch = now;
    },
    frame(id, op, now, raw) {
      const s = op.subject;
      let kind = op.kind;
      if (s) {
        let label;
        if (s === "$SYS.REQ.USER.INFO") label = "identity";
        else if (s.startsWith("trellis.auth.admission.")) label = "admission";
        else if (s.startsWith("live.")) {
          label = "live";
          // Join the actual opening delivery to its SUB by connection and
          // SID. An earlier Live SUB can belong to a different route.
          if (op.kind === "sub")
            subscriptions.set(id + ":" + op.sid, frames.length);
          if (op.kind === "msg" && !openedWatch) {
            const index = subscriptions.get(id + ":" + op.sid);
            assert(index !== undefined);
            frames[index][2] = "sub-opening";
            label = "opening";
            openedWatch = true;
          } else if (
            op.kind === "msg" &&
            (op.body[0] === 0x44 || op.body[0] === 0x47)
          )
            label = "data";
        } else if (s.startsWith("trellis.auth.")) label = "auth";
        else if (
          s.startsWith("$JS.API.") &&
          s.includes(".KV_TRELLIS_AUTH_REVOCATIONS")
        ) {
          label = s.startsWith("$JS.API.CONSUMER.CREATE.")
            ? "mirror-create"
            : s.startsWith("$JS.API.CONSUMER.INFO.")
              ? "mirror-info"
              : s.startsWith("$JS.API.CONSUMER.MSG.NEXT.")
                ? "mirror-pull"
                : "mirror-stream";
        } else if (
          s.startsWith("$JS.API.STREAM.MSG.GET.KV_TRELLIS_AUTH_MATERIAL")
        )
          label = "material";
        else if (op.kind === "msg" && pending.has(s)) {
          label = pending.get(s) + "-reply";
          if (
            label === "live-reply" &&
            !openedWatch &&
            Buffer.from(raw).includes("NATS/1.0 503")
          )
            label = "no-responders";
          pending.delete(s);
        } else return;
        if (op.kind === "pub" && op.reply) pending.set(op.reply, label);
        kind += "-" + label;
      }
      frames.push([id, now, kind]);
    },
    fleet(count) {
      // Only include the sockets that actually served this Watch wave.
      // Background connections can finish admission after the last reading.
      const [provider, subscribed] = frames.find(
        ([, , kind]) => kind === "sub-opening",
      );
      const viewers = frames
        .filter(([, , kind]) => kind === "msg-data")
        .map(([id]) => id);
      const peers = new Set([provider, ...viewers]);
      assert.equal(viewers.length, count);
      assert.equal(peers.size, count + 1);
      const last = (kind) =>
        Math.max(
          ...Array.from(peers, (id) => {
            const frame = frames.findLast(
              ([socket, , name]) => socket === id && name === kind,
            );
            assert(frame && Number.isFinite(frame[1]) && frame[1] >= 0, kind);
            return frame[1];
          }),
        );
      return [last("accept"), last("msg-admission-reply"), subscribed];
    },
    reportTransactions() {
      const recent = transactions().filter((line) => !prior.has(line));
      for (const line of recent) {
        let fields;
        try {
          fields = JSON.parse(line).fields;
        } catch {
          continue;
        }
        if (!["admit_connection", "own_context"].includes(fields?.op)) continue;
        const { op, attempts, elapsed_us, retry_us } = fields;
        assert([attempts, elapsed_us, retry_us].every(Number.isSafeInteger));
        console.log(["TX", run, op, attempts, elapsed_us, retry_us].join(","));
      }
    },
    finish(fresh) {
      this.reportTransactions();
      // In this one-viewer run, each refused opening produces exactly one
      // broker reply before the next publish. Use the actual serving SUB.
      const pubs = frames.filter(([, , kind]) => kind === "pub-live");
      const refused = frames.filter(
        ([, , kind]) => kind === "msg-no-responders",
      ).length;
      const first = pubs[0][1];
      const accepted = pubs[refused][1];
      const sub = frames.find(([, , kind]) => kind === "sub-opening")[1];
      const offer = frames.find(([, , kind]) => kind === "msg-live-reply")[1];
      assert(
        first <= accepted &&
          sub <= accepted &&
          accepted <= offer &&
          offer <= fresh,
      );
      frames.push([0, fresh, "fresh"]);
      for (const [id, ms, kind] of frames.sort((a, b) => a[1] - b[1])) {
        if (ms > fresh) continue;
        assert(Number.isFinite(ms) && ms >= 0);
        console.log(["WIRE", run, id, ms.toFixed(3), kind].join(","));
      }
      return [run, first, sub, refused, accepted, offer, fresh].join(",");
    },
  };
}
