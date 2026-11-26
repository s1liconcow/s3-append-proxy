import api, { AppendLog } from "../worker.mjs";
import { sha256 } from "../http.mjs";

export class TestLog extends AppendLog {
  inject(on) {
    if (on) {
      this.sql.exec(`CREATE TRIGGER fail_record BEFORE INSERT ON records
        WHEN NEW.request_id = 'injected' BEGIN SELECT RAISE(ABORT, 'injected test failure'); END`);
    } else {
      this.sql.exec("DROP TRIGGER fail_record");
    }
  }

  fillStaging() {
    // Hold the local alarm outside this event so the capacity boundary is deterministic.
    return this.ctx.blockConcurrencyWhile(async () => {
      const full = new Uint8Array(1048576);
      const digest = await sha256(full);
      for (let i = 0; i < 31; i++) {
        const response = await this.append("capacity", String(i), full.buffer, digest, null);
        if (response.status !== 201) throw new Error("Failed to stage the capacity fixture");
      }
      const last = full.slice(1);
      await this.append("capacity", "almost", last.buffer, await sha256(last), null);
      const bytes = new Uint8Array([65, 66]);
      const records = await Promise.all(["fits", "full"].map(async (id, i) =>
        ({ id, length: 1, offset: null, digest: await sha256(bytes.subarray(i, i + 1)) })));
      return this.appendBatch("capacity", records, bytes.buffer);
    });
  }
}

export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path === "/fault/on" || path === "/fault/off") {
      await env.LOGS.getByName("rollback").inject(path === "/fault/on");
      return new Response(null, { status: 204 });
    }
    if (path === "/capacity") return Response.json(await env.LOGS.getByName("capacity").fillStaging());
    return api.fetch(request, env);
  },
};
