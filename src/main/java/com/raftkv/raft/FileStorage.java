package com.raftkv.raft;

import com.raftkv.json.Json;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.CRC32;

/**
 * Crash-safe on-disk storage.
 *
 * <pre>
 *   state.json     {"term":..,"votedFor":..}          replaced atomically (temp file + rename)
 *   snapshot.bin   [index][term][len][data]           replaced atomically
 *   log.dat        [len:int][crc32:int][entry json]*  append-only, fsync'd on every append
 * </pre>
 *
 * On startup, the log is scanned record by record; a torn write from a crash
 * (short read or checksum mismatch) ends the scan and the tail is truncated, so the
 * node restarts with exactly the entries that were durably written.
 */
public final class FileStorage implements Storage {
    private final Path dir;
    private final Path statePath;
    private final Path snapshotPath;
    private final Path logPath;
    private FileChannel logChannel;
    /** In-memory mirror of the log file, so truncation/compaction can rewrite it. */
    private final List<LogEntry> entries = new ArrayList<>();
    private int recoveredTornRecords;

    public FileStorage(Path dir) {
        this.dir = dir;
        this.statePath = dir.resolve("state.json");
        this.snapshotPath = dir.resolve("snapshot.bin");
        this.logPath = dir.resolve("log.dat");
    }

    /** Number of corrupt/torn records discarded during the last load (for tests and logs). */
    public int recoveredTornRecords() {
        return recoveredTornRecords;
    }

    @Override
    public synchronized PersistentState load() {
        try {
            Files.createDirectories(dir);
            long term = 0;
            String votedFor = null;
            if (Files.exists(statePath)) {
                Map<String, Object> st = Json.parseObject(Files.readString(statePath));
                term = Json.getLong(st, "term");
                votedFor = Json.getString(st, "votedFor");
            }
            long snapIndex = 0, snapTerm = 0;
            byte[] snapshot = new byte[0];
            if (Files.exists(snapshotPath)) {
                ByteBuffer b = ByteBuffer.wrap(Files.readAllBytes(snapshotPath));
                snapIndex = b.getLong();
                snapTerm = b.getLong();
                snapshot = new byte[b.getInt()];
                b.get(snapshot);
            }
            entries.clear();
            long validBytes = readLog();
            logChannel = FileChannel.open(logPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.READ);
            if (logChannel.size() > validBytes) {
                logChannel.truncate(validBytes); // drop the torn tail
                logChannel.force(true);
            }
            logChannel.position(validBytes);
            final long si = snapIndex;
            entries.removeIf(e -> e.index() <= si);
            return new PersistentState(term, votedFor, snapIndex, snapTerm, snapshot, List.copyOf(entries));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private long readLog() throws IOException {
        recoveredTornRecords = 0;
        if (!Files.exists(logPath)) return 0;
        byte[] all = Files.readAllBytes(logPath);
        ByteBuffer b = ByteBuffer.wrap(all);
        long valid = 0;
        boolean torn = false;
        while (b.remaining() >= 8) {
            int len = b.getInt();
            int crc = b.getInt();
            if (len < 0 || len > b.remaining()) {
                torn = true;
                break;
            }
            byte[] payload = new byte[len];
            b.get(payload);
            CRC32 c = new CRC32();
            c.update(payload);
            if ((int) c.getValue() != crc) {
                torn = true;
                break;
            }
            LogEntry e = LogEntry.fromMap(Json.parseObject(new String(payload, StandardCharsets.UTF_8)));
            entries.removeIf(x -> x.index() >= e.index()); // a later record supersedes (after truncation)
            entries.add(e);
            valid = b.position();
        }
        // A torn record is either a bad length/checksum, or a partial header at the very end.
        if (torn || (b.remaining() > 0 && b.remaining() < 8)) recoveredTornRecords = 1;
        return valid;
    }

    @Override
    public synchronized void saveHardState(long term, String votedFor) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("term", term);
        m.put("votedFor", votedFor);
        writeAtomically(statePath, Json.write(m).getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public synchronized void append(List<LogEntry> newEntries) {
        try {
            ByteArrayOutputStream buf = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(buf);
            for (LogEntry e : newEntries) writeRecord(out, e);
            logChannel.write(ByteBuffer.wrap(buf.toByteArray()));
            logChannel.force(false); // the entry must be on disk before we acknowledge it
            entries.addAll(newEntries);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public synchronized void truncateFrom(long index) {
        entries.removeIf(e -> e.index() >= index);
        rewriteLog();
    }

    @Override
    public synchronized void saveSnapshot(long index, long term, byte[] data, List<LogEntry> remaining) {
        ByteBuffer b = ByteBuffer.allocate(20 + data.length);
        b.putLong(index).putLong(term).putInt(data.length).put(data);
        writeAtomically(snapshotPath, b.array()); // snapshot first: if we crash before the log rewrite, entries are just duplicates
        entries.clear();
        entries.addAll(remaining);
        rewriteLog();
    }

    private static void writeRecord(DataOutputStream out, LogEntry e) throws IOException {
        byte[] payload = Json.write(e.toMap()).getBytes(StandardCharsets.UTF_8);
        CRC32 c = new CRC32();
        c.update(payload);
        out.writeInt(payload.length);
        out.writeInt((int) c.getValue());
        out.write(payload);
    }

    /** Rewrites the whole log file atomically (rare: only on conflicts and compaction). */
    private void rewriteLog() {
        try {
            ByteArrayOutputStream buf = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(buf);
            for (LogEntry e : entries) writeRecord(out, e);
            logChannel.close();
            writeAtomically(logPath, buf.toByteArray());
            logChannel = FileChannel.open(logPath, StandardOpenOption.WRITE, StandardOpenOption.READ);
            logChannel.position(logChannel.size());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Write to a temp file, fsync, then rename over the target: readers see old or new, never half. */
    private void writeAtomically(Path target, byte[] bytes) {
        Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ch.write(ByteBuffer.wrap(bytes));
            ch.force(true);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        try {
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public synchronized void close() {
        try {
            if (logChannel != null) logChannel.close();
        } catch (IOException ignored) {
            // closing on shutdown; nothing useful to do
        }
    }
}
