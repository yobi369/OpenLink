# Physical power-loss validation runbook

## Purpose

The automated suite now verifies SQLite WAL mode, FULL synchronous commits,
fullfsync/checkpoint_fullfsync requests, abrupt process termination after commit,
and rollback of an uncommitted transaction after process death.

Those tests do **not** simulate loss of electrical power to the storage device.
This runbook defines the additional evidence required before making a hardware
power-loss durability claim.

## Required isolated test setup

- A disposable Linux host with a dedicated local SSD and a supported filesystem.
- A remotely controlled power relay or test UPS capable of removing power.
- A serial/remote management channel independent of the test host's power.
- A dedicated test database; never use production data.
- A watchdog/controller that records the last acknowledged transaction ID.
- A repeatable restore image and a verified backup.

Do not run this experiment on a laptop containing user data or on a shared
production host.

## Test protocol

1. Record kernel, SQLite version, filesystem, mount options, block-device model,
   firmware, and storage-cache configuration.
2. Initialize a fresh database and run `PRAGMA integrity_check`.
3. Repeatedly write a monotonically increasing transaction ID and payload hash.
   A transaction is acknowledged to the controller only after SQLite reports
   COMMIT success.
4. Randomly cut host power at different points: before BEGIN, during writes,
   immediately before COMMIT, immediately after COMMIT, and during WAL checkpoint.
5. Restore power, restart the host, open the database, and run
   `PRAGMA integrity_check`.
6. Verify that every acknowledged transaction is present and internally
   consistent; unacknowledged transactions may be present or absent but must
   never be partially applied.
7. Repeat at least 1,000 cuts across the supported filesystem/device profile.
8. Repeat with the actual deployment storage stack, including virtual disks,
   cloud block storage, RAID controller, or write cache where applicable.
9. Preserve raw logs, power-cut timestamps, transaction IDs, integrity-check
   output, and database hashes as experiment artifacts.

## Acceptance criteria

- No acknowledged transaction is lost.
- No database corruption or partial transaction is observed.
- Unacknowledged transaction outcomes remain atomic.
- Recovery is repeatable after every power restoration.
- Results are reproduced on every supported hardware/storage profile.

## Status

Not yet executed. GitHub Actions cannot physically remove power from a storage
device. Until this runbook is performed on the target hardware, OpenLink must
claim only process-crash recovery and SQLite's configured durability mode—not
proven physical power-loss durability.
