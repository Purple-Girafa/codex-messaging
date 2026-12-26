import { expect } from "bun:test";
import { type NatsConnection, StringCodec } from "nats";
import { type Client, until } from "./session-it-helpers";

export async function verifyStaleSession(o: {
	agent: string;
	targetHost: string;
	broker: NatsConnection;
	source: Client;
	target: Client;
}): Promise<void> {
	const { agent, targetHost, broker, source, target } = o;
	const oldAddress = `${agent}/${targetHost}/old`;
	const currentAddress = `${agent}/${targetHost}/${target.handle}`;
	const codec = StringCodec();

	async function advertise(handle: string, seq: number) {
		broker.publish(
			`agents.${agent}.heartbeat`,
			codec.encode(
				JSON.stringify({
					v: 1,
					type: "heartbeat",
					from: agent,
					ts: new Date().toISOString(),
					card: {
						v: 1,
						runtime: "test",
						accepts: ["dm", "session"],
						host_label: targetHost,
						hub_id: "a111111111111111",
						seq,
						active_age_s: 0,
						peer_hosts: [],
						instances: [{ handle }],
					},
				}),
			),
		);
		await broker.flush();
	}

	// Both real fixture hubs have automatic heartbeats disabled in this test.
	// The private loopback publisher controls exactly when the stale card changes.
	expect(
		await until(async () => {
			await advertise("old", 1);
			return (await source.call("nats_directory")).text.includes(oldAddress);
		}),
	).toBe(true);
	const sent = await source.call("nats_send_session", {
		to: oldAddress,
		text: "stale fixture",
	});
	expect(sent.isError).toBe(false);
	const msgId = sent.text.match(/msg_id (msg-[a-z0-9-]+-[a-f0-9]{32})/)?.[1];
	if (!msgId) throw new Error("No message ID in the stale session send");
	expect(
		await until(() =>
			source.events.some((e) => e.meta.session_error === "unknown_session"),
		),
	).toBe(true);
	const nack = source.events.find(
		(e) => e.meta.session_error === "unknown_session",
	);
	expect(nack?.meta.encrypted).toBe("true");
	expect(nack?.content).toContain(msgId);
	expect(target.events.some((e) => e.content.includes("stale fixture"))).toBe(
		false,
	);

	expect(
		await until(async () => {
			await advertise(target.handle, 2);
			return (await source.call("nats_directory")).text.includes(
				currentAddress,
			);
		}),
	).toBe(true);
	const refused = await source.call("nats_send_session", {
		to: oldAddress,
		text: "locally refused",
	});
	expect(refused.isError).toBe(true);
	expect(refused.text).toContain("unknown_target");
	expect(
		(
			await source.call("nats_send_session", {
				to: currentAddress,
				text: "current fixture",
			})
		).isError,
	).toBe(false);
	expect(
		await until(() =>
			target.events.some((e) => e.content.includes("current fixture")),
		),
	).toBe(true);
}
