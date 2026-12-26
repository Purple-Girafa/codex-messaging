import { expect, test } from "bun:test";
import { AskRegistry, newWireId } from "../codex-asks";

const gate = { verified: true, requireVerified: true };
const peer = "peer-a";
const address = "peer-a/laptop/main";

function register(registry: AskRegistry, toPath?: string) {
	const msgId = newWireId("msg", "host-a");
	const askId = newWireId("ask");
	registry.register({ clientId: "fixture", peer, msgId, askId, toPath });
	return { msgId, askId };
}

test("two valid IDs must identify the same pending ask", async () => {
	const registry = new AskRegistry();
	const a = register(registry);
	const b = register(registry);
	const contradictory = { in_reply_to: a.msgId, ask_id: b.askId };
	expect(
		registry.handle(peer, { ...contradictory, status: "working" }, gate),
	).toBe(false);
	expect(
		registry.handle(peer, { ...contradictory, status: "done" }, gate),
	).toBe(false);
	expect(registry.statuses(a.askId)).toEqual([]);
	expect(registry.statuses(b.askId)).toEqual([]);
	expect(registry.size).toBe(2);

	for (const pending of [a, b]) {
		expect(pending.msgId).toMatch(/^msg-host-a-[a-f0-9]{32}$/);
		expect(
			registry.handle(
				peer,
				{
					in_reply_to: pending.msgId,
					ask_id: pending.askId,
					status: "done",
				},
				gate,
			),
		).toBe(true);
		expect(await registry.wait(pending.askId, 100, 1)).toMatchObject({
			outcome: "reply",
			in_reply_to: pending.msgId,
			ask_id: pending.askId,
		});
	}
});

test("a correct ask ID does not excuse a wrong or malformed explicit wire reference", () => {
	const registry = new AskRegistry();
	const pending = register(registry);
	for (const in_reply_to of [newWireId("msg", "host-a"), "bad id", 12, ""]) {
		expect(
			registry.handle(
				peer,
				{
					in_reply_to,
					ask_id: pending.askId,
					status: "done",
				},
				gate,
			),
		).toBe(false);
	}
	expect(registry.size).toBe(1);
});

test("old peers supplying only one correlation ID still settle", async () => {
	const registry = new AskRegistry();
	const a = register(registry);
	const b = register(registry);
	expect(
		registry.handle(peer, { in_reply_to: a.msgId, status: "done" }, gate),
	).toBe(true);
	expect(registry.handle(peer, { ask_id: b.askId, status: "done" }, gate)).toBe(
		true,
	);
	for (const pending of [a, b]) {
		expect(await registry.wait(pending.askId, 100, 1)).toMatchObject({
			outcome: "reply",
			in_reply_to: pending.msgId,
		});
	}
});

test("only a consistent routing refusal cancels a named-session ask", async () => {
	const registry = new AskRegistry();
	const pending = register(registry, address);
	const frame = {
		in_reply_to: pending.msgId,
		session_error: "unknown_session",
	};
	expect(
		registry.handle(peer, { ...frame, ask_id: newWireId("ask") }, gate),
	).toBe(false);
	expect(registry.size).toBe(1);
	expect(registry.handle(peer, frame, gate)).toBe(true);
	expect(await registry.wait(pending.askId, 100, 1)).toMatchObject({
		outcome: "cancelled",
		reason: "unknown_session",
	});
});
