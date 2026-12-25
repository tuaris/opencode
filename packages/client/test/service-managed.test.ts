import { NodeFileSystem } from "@effect/platform-node"
import { expect, test } from "bun:test"
import { Effect } from "effect"
import { rm } from "node:fs/promises"
import { Service as EffectService } from "../src/effect/service"
import { Service as PromiseService, type EnsureOptions } from "../src/promise/service"
import { decide } from "../src/service-probe"
import { serviceFixture } from "./fixture/service-fixture"
import { accelerate } from "./fixture/service-timing"

const effectEnsure = accelerate(EffectService.ensure)
const clients = [
  ["promise", accelerate(PromiseService.ensure)],
  [
    "effect",
    (options: EnsureOptions, overrides?: Parameters<typeof effectEnsure>[1]) =>
      Effect.runPromise(effectEnsure(options, overrides).pipe(Effect.provide(NodeFileSystem.layer))),
  ],
] as const

const alive = (pid: number) => {
  try {
    process.kill(pid, 0)
    return true
  } catch {
    return false
  }
}

test.each(clients)("%s: an unresponsive managed service is neither stopped nor replaced", async (_name, ensure) => {
  await using fixture = await serviceFixture()
  fixture.spawn("hanging")
  await fixture.waitForFile()
  const before = await Bun.file(fixture.registration).json()
  const starts: string[] = []

  // The deadline allows about ten probes; an unmanaged service is replaced after three.
  await expect(
    ensure(
      {
        file: fixture.registration,
        version: "test",
        managed: true,
        command: fixture.command("record-start"),
        onStart: (reason) => starts.push(reason),
      },
      { promiseTimeout: 1_200, managedTimeout: 400 },
    ),
  ).rejects.toThrow("Timed out waiting for the background service to answer")

  expect(starts).toEqual([])
  expect(alive(before.pid)).toBe(true)
  expect(await Bun.file(fixture.registration).json()).toEqual(before)
})

test.each(clients)("%s: a missing managed service is reported, not started", async (_name, ensure) => {
  await using fixture = await serviceFixture()
  const starts: string[] = []

  await expect(
    ensure(
      {
        file: fixture.registration,
        managed: true,
        command: fixture.command("coordinated"),
        onStart: (reason) => starts.push(reason),
      },
      { managedTimeout: 400 },
    ),
  ).rejects.toThrow("Start it with its service manager")

  expect(starts).toEqual([])
  expect(await Bun.file(fixture.registration).exists()).toBe(false)
})

test.each(clients)("%s: a client waits for a managed service that is restarting", async (_name, ensure) => {
  await using fixture = await serviceFixture()
  await rm(fixture.registration, { force: true })
  const pending = ensure({ file: fixture.registration, managed: true, command: [] }, { managedTimeout: 5_000 })
  await Bun.sleep(300)
  fixture.spawn("graceful")
  await fixture.waitForFile()

  expect((await pending).url).toBe((await Bun.file(fixture.registration).json()).url)
})

test("a version mismatch fails instead of replacing a managed service", () => {
  const service = {
    info: { url: "http://127.0.0.1:4096", pid: 4242, version: "1.0.0" },
    endpoint: { url: "http://127.0.0.1:4096" },
    version: "1.0.0",
    state: "ready",
    compatible: true,
  } as const
  expect(decide(service, { version: "2.0.0", managed: true })._tag).toBe("fail")
  expect(decide(service, { version: "2.0.0" })._tag).toBe("replace")
  expect(decide(service, { managed: true })._tag).toBe("reuse")
})
