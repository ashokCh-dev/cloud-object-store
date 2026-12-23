# Try it on two computers

This runs the whole cluster on two computers in the same network, for example two laptops on one Wi-Fi. It takes about 15 minutes, most of it for building the images on the second computer.

```
computer A: controller c1      workers 1 and 2   (rack "computer-a")
computer B: controllers c2, c3 workers 3 and 4   (rack "computer-b")
```

The two copies of every chunk are always on different computers. Both computers need Docker with Compose v2 and this repository.

## 1. Find the two addresses

They must be addresses the computers use to reach *each other*, such as `192.168.1.10`.

- Linux: `ip -4 addr`
- Windows, also with WSL2: `ipconfig` in PowerShell, the IPv4 address of the Wi-Fi or Ethernet adapter. Not the address inside WSL.

`ping` from each to the other. If that fails, note that university and guest networks often keep devices apart: use a phone's hotspot instead. Windows may also just block ping; step 4 tests what matters.

## 2. Prepare on A

```bash
scripts/two_machines.sh prepare <address of A> <address of B>
```

Copy `two.tar.gz` to the project folder on B and unpack it there:

```bash
tar -xzf two.tar.gz && rm two.tar.gz
```

It contains the keys of this test cluster. Use a USB stick or `scp`, not a public place.

## 3. Open the ports

**Docker inside WSL2** (not Docker Desktop): other computers cannot reach WSL by themselves. This prints the commands for an administrator PowerShell:

```bash
scripts/two_machines.sh windows a       # on B: windows b
```

Run them again after a restart, because the address of WSL changes. The commands to undo it are printed too.

**Docker Desktop:** allow it when the Windows firewall asks. **Linux with a firewall:** open 8801 and 9001-9002 on A, and 8802-8803 and 9003-9004 on B.

## 4. Start

```bash
scripts/two_machines.sh up a            # on B: up b
scripts/two_machines.sh reach           # on both: every line should say ok
scripts/two_machines.sh osc status      # 4 workers alive, 3 controllers
```

If a line says `NOT REACHED`, the ports of step 3 are not open on that computer.

## 5. Break it

On **B**, start this and leave it running. It uploads and reads all the time and prints every interruption:

```bash
scripts/two_machines.sh watch
```

| Do this | What should happen |
|---|---|
| Switch off Wi-Fi on **A** | Short interruptions for about 10 s: until another controller leads, if c1 was leading, and until A's workers are considered dead. Then B goes on alone: it has two of the three controllers and a copy of every chunk. After about 40 s it makes second copies on its own workers |
| Switch it on again | A catches up, its chunks are checked, extra copies are removed. See `osc events` |
| Put A to sleep, or switch it off without shutting down | The same |
| Switch off Wi-Fi on **B** | Nothing changes in the window on B. On A everything stops with `no_leader`: one of three controllers cannot know whether the others are still working |

Press Ctrl+C at the end. Every confirmed upload is read again and compared.

Send a large file too, and interrupt the network in the middle:

```bash
cp some-video.mp4 demo-data/ && scripts/two_machines.sh osc upload some-video.mp4
```

## 6. Clean up

```bash
scripts/two_machines.sh down a -v       # on B: down b -v. This deletes the stored test data
```

On Windows, also run the commands under "Undo" from step 3. Then delete `.two/` on both.

## What this shows and what it does not

It shows real network delays, a real broken connection and two clocks. With only two computers, one of them must hold two controllers, and losing that one stops the service until it is back. No data is lost by that. For surviving the loss of *any* computer, use three.
