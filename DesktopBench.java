/*
 * DesktopBench usage
 *
 * Requirements:
 * - JDK 11 or newer (the Java source-file launcher is used below).
 * - Git installed and available on PATH; startup checks this and reports a
 *   specific error if Git cannot be found.
 * - No internet access is needed; Git operations use a temporary local repository.
 *
 * Run:
 * 1. Open Terminal (macOS/Linux) or PowerShell/Command Prompt (Windows).
 * 2. Change to the folder containing this file, for example:
 *      macOS:  cd "/Users/<username>/code/performance test"
 *      Windows: cd "C:\path\to\folder"
 * 3. Check the tools:
 *      java -version
 *      git --version
 * 4. Start the benchmark:
 *      java DesktopBench.java
 *
 * If source-file launching is unavailable, compile and run it instead:
 *      javac DesktopBench.java
 *      java DesktopBench
 * This alternative leaves DesktopBench.class in the current folder.
 *
 * The benchmark prints a comparison table for CPU SHA-256 throughput, temporary
 * disk write/read throughput, and 24 branch switches in a generated Git repo.
 * It writes a 256 MiB temporary file; reads may be served from cache. It does
 * not modify an existing repository. A desktop-bench-* work folder and
 * DesktopBench-results.csv are created beside this source file when using the
 * source launcher; existing CSV results are preserved. In compiled mode, both
 * are placed in the launch folder.
 * Temporary benchmark data is removed on completion or graceful Ctrl+C.
 * The CSV includes the machine name from COMPUTERNAME, HOSTNAME, HOST, or the
 * local hostname command; if none is available, it records "unknown" and warns.
 * At 4 minutes 30 seconds the benchmark is interrupted and cleanup starts;
 * 5 minutes is the hard cutoff. A stalled filesystem may prevent cleanup
 * before that cutoff.
 */

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

public class DesktopBench {
    static final long LIMIT_NANOS = TimeUnit.MINUTES.toNanos(4) + TimeUnit.SECONDS.toNanos(30);
    static final long HARD_STOP_NANOS = TimeUnit.MINUTES.toNanos(5);
    static final int RUNNING = 0;
    static final int FINISHED = 1;
    static final int TIMED_OUT = 2;
    static final AtomicInteger RUN_STATE = new AtomicInteger(RUNNING);
    static final AtomicReference<Process> ACTIVE_GIT_PROCESS = new AtomicReference<>();
    static volatile long deadline;
    static volatile long hardStopAt;
    static volatile Path root;
    static volatile boolean cleanupStarted;
    static volatile boolean cleanupComplete;
    static volatile Thread benchmarkThread;
    static double cpuHashesPerSecond;
    static int cpuWorkerCount;
    static double diskWriteMiBPerSecond;
    static double diskReadMiBPerSecond;
    static double gitAverageSeconds;
    static double gitMinSeconds;
    static double gitMaxSeconds;

    public static void main(String[] args) throws Exception {
        long started = System.nanoTime();
        deadline = started + LIMIT_NANOS;
        hardStopAt = started + HARD_STOP_NANOS;
        benchmarkThread = Thread.currentThread();

        Thread watchdog = new Thread(() -> {
            try {
                long left = deadline - System.nanoTime();
                if (left > 0) TimeUnit.NANOSECONDS.sleep(left);
            } catch (InterruptedException e) {
                return;
            }
            if (!RUN_STATE.compareAndSet(RUNNING, TIMED_OUT)) return;
            System.err.println("Time limit reached; stopping the benchmark and cleaning temporary data.");
            System.err.flush();
            Thread mainThread = benchmarkThread;
            if (mainThread != null) mainThread.interrupt();
        }, "benchmark-time-limit");
        watchdog.setDaemon(true);
        watchdog.start();

        Runtime.getRuntime().addShutdownHook(new Thread(DesktopBench::shutdownCleanup));
        Thread hardStop = new Thread(() -> {
            try {
                long left = hardStopAt - System.nanoTime();
                if (left > 0) TimeUnit.NANOSECONDS.sleep(left);
            } catch (InterruptedException e) {
                return;
            }
            if (!cleanupComplete) {
                System.err.println("Hard stop reached before cleanup completed; temporary data may remain at: " + root);
                System.err.flush();
                Runtime.getRuntime().halt(124);
            }
        }, "benchmark-hard-stop");
        hardStop.setDaemon(true);
        hardStop.start();

        checkGitAvailable();
        root = Files.createTempDirectory(workingDirectory(), "desktop-bench-");
        System.out.println("Temporary test data: " + root);

        try {
            cpuTest();
            diskTest();
            gitTest();
        } finally {
            RUN_STATE.compareAndSet(RUNNING, FINISHED);
            cleanup();
            if (RUN_STATE.get() == TIMED_OUT) System.exit(124);
        }
        double totalSeconds = seconds(System.nanoTime() - started);
        saveResults(totalSeconds);
        printResults(totalSeconds);
    }

    static void cpuTest() throws Exception {
        checkTime();
        int workers = Math.max(1, Math.min(Runtime.getRuntime().availableProcessors(), 8));
        cpuWorkerCount = workers;
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        AtomicBoolean stop = new AtomicBoolean(false);
        long[] counts = new long[workers];
        List<Future<?>> tasks = new ArrayList<>();
        byte[] input = new byte[32 * 1024];
        new Random(42).nextBytes(input);

        System.out.printf("%nRunning CPU test: SHA-256, %d worker(s), 15 seconds%n", workers);
        long start = System.nanoTime();
        try {
            for (int i = 0; i < workers; i++) {
                final int index = i;
                tasks.add(pool.submit(() -> {
                    try {
                        MessageDigest digest = MessageDigest.getInstance("SHA-256");
                        long count = 0;
                        long checksum = 0;
                        while (!stop.get()) {
                            digest.update(input);
                            checksum += digest.digest()[0];
                            count++;
                        }
                        counts[index] = count;
                        if (checksum == Long.MIN_VALUE) System.out.println(checksum);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }));
            }
            long end = start + TimeUnit.SECONDS.toNanos(15);
            while (System.nanoTime() < end) {
                checkTime();
                Thread.sleep(100);
            }
        } finally {
            stop.set(true);
            pool.shutdown();
            if (!pool.awaitTermination(5, TimeUnit.SECONDS)) {
                pool.shutdownNow();
                if (!pool.awaitTermination(1, TimeUnit.SECONDS))
                    throw new IOException("CPU worker threads did not stop");
            }
        }

        long total = 0;
        for (Future<?> task : tasks) task.get();
        for (long count : counts) total += count;
        cpuHashesPerSecond = total / seconds(System.nanoTime() - start);
    }

    static void diskTest() throws Exception {
        checkTime();
        Path file = root.resolve("io-test.bin");
        int chunkSize = 1024 * 1024;
        int chunks = 256;
        ByteBuffer buffer = ByteBuffer.allocateDirect(chunkSize);
        byte[] data = new byte[chunkSize];
        new Random(1234).nextBytes(data);
        buffer.put(data);

        System.out.println("\nRunning disk test: write 256 MiB (including force), then read it back");
        long start = System.nanoTime();
        try (FileChannel out = FileChannel.open(file, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            for (int i = 0; i < chunks; i++) {
                checkTime();
                buffer.clear();
                while (buffer.hasRemaining()) out.write(buffer);
            }
            out.force(true);
        }
        double writeSeconds = seconds(System.nanoTime() - start);
        diskWriteMiBPerSecond = chunks / writeSeconds;

        start = System.nanoTime();
        long bytesRead = 0;
        try (FileChannel in = FileChannel.open(file, StandardOpenOption.READ)) {
            buffer.clear();
            int n;
            while ((n = in.read(buffer)) != -1) {
                checkTime();
                bytesRead += n;
                buffer.clear();
            }
        }
        double readSeconds = seconds(System.nanoTime() - start);
        diskReadMiBPerSecond = (bytesRead / 1024.0 / 1024.0) / readSeconds;
    }

    static void gitTest() throws Exception {
        checkTime();
        Path repo = root.resolve("repo");
        Files.createDirectory(repo);

        System.out.println("\nRunning Git test: synthetic repo, 1,200 files; 24 branch switches");
        git(repo, "init", "-q");
        git(repo, "checkout", "-q", "-b", "baseline");
        git(repo, "config", "user.name", "Benchmark");
        git(repo, "config", "user.email", "benchmark@example.invalid");

        for (int i = 0; i < 1200; i++) {
            checkTime();
            writeGitFile(repo, i, 1000L + i);
        }
        git(repo, "add", "-A");
        git(repo, "commit", "-q", "-m", "baseline");

        git(repo, "checkout", "-q", "-b", "alternate");
        for (int i = 0; i < 600; i++) {
            checkTime();
            writeGitFile(repo, i, 9000L + i);
        }
        for (int i = 1200; i < 1300; i++) writeGitFile(repo, i, 9000L + i);
        for (int i = 1100; i < 1200; i++) Files.delete(repo.resolve(fileName(i)));
        git(repo, "add", "-A");
        git(repo, "commit", "-q", "-m", "alternate");
        git(repo, "checkout", "-q", "baseline");

        long total = 0;
        long min = Long.MAX_VALUE;
        long max = 0;
        for (int i = 0; i < 12; i++) {
            checkTime();
            long elapsed = timedCheckout(repo, "alternate");
            total += elapsed;
            min = Math.min(min, elapsed);
            max = Math.max(max, elapsed);
            elapsed = timedCheckout(repo, "baseline");
            total += elapsed;
            min = Math.min(min, elapsed);
            max = Math.max(max, elapsed);
        }
        gitAverageSeconds = total / 24.0 / 1e9;
        gitMinSeconds = min / 1e9;
        gitMaxSeconds = max / 1e9;
    }

    static long timedCheckout(Path repo, String branch) throws Exception {
        long start = System.nanoTime();
        git(repo, "checkout", "-q", branch);
        return System.nanoTime() - start;
    }

    static void writeGitFile(Path repo, int i, long seed) throws IOException {
        byte[] bytes = new byte[4096];
        new Random(seed).nextBytes(bytes);
        Files.write(repo.resolve(fileName(i)), bytes);
    }

    static String fileName(int i) {
        return String.format(Locale.ROOT, "file-%04d.bin", i);
    }

    static void checkGitAvailable() throws IOException, InterruptedException {
        Process process;
        try {
            process = new ProcessBuilder("git", "--version")
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .redirectError(ProcessBuilder.Redirect.DISCARD)
                .start();
        } catch (IOException e) {
            throw new IOException(
                "Git was not found on PATH. Install Git or add its installation folder to PATH, then rerun.",
                e);
        }

        try {
            if (!process.waitFor(5, TimeUnit.SECONDS))
                throw new IOException("Timed out checking Git. Ensure `git --version` completes promptly.");
            if (process.exitValue() != 0)
                throw new IOException("Git was found on PATH, but `git --version` failed with exit code "
                    + process.exitValue() + ".");
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                try {
                    process.waitFor(1, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    static void git(Path dir, String... args) throws Exception {
        checkTime();
        List<String> command = new ArrayList<>();
        command.add("git");
        command.addAll(Arrays.asList(args));
        Process process;
        synchronized (DesktopBench.class) {
            if (cleanupStarted) throw new IOException("Cannot run Git after cleanup has started");
            process = new ProcessBuilder(command)
                .directory(dir.toFile())
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .redirectError(ProcessBuilder.Redirect.DISCARD)
                .start();
            ACTIVE_GIT_PROCESS.set(process);
        }

        try {
            long left = deadline - System.nanoTime();
            if (left <= 0 || !process.waitFor(Math.min(left, TimeUnit.SECONDS.toNanos(60)),
                    TimeUnit.NANOSECONDS)) {
                throw new IOException("Git command timed out: " + String.join(" ", command));
            }
            if (process.exitValue() != 0)
                throw new IOException("Git command failed (exit " + process.exitValue() + "): "
                    + String.join(" ", command));
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                try {
                    process.waitFor(2, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (!process.isAlive()) ACTIVE_GIT_PROCESS.compareAndSet(process, null);
        }
    }

    static void checkTime() throws IOException, InterruptedException {
        if (Thread.currentThread().isInterrupted())
            throw new InterruptedException("Benchmark interrupted");
        if (System.nanoTime() >= deadline) throw new IOException("Time limit reached");
    }

    static double seconds(long nanos) {
        return nanos / 1_000_000_000.0;
    }

    static void printResults(double totalSeconds) {
        String line = "+----------------------+--------------+--------------+---------------------------------------------+";
        System.out.println("\nBenchmark results");
        System.out.println(line);
        System.out.printf("| %-20s | %-12s | %-12s | %-43s |%n",
            "Benchmark", "Result", "Unit", "Conditions");
        System.out.println(line);
        resultRow("CPU", String.format(Locale.ROOT, "%.0f", cpuHashesPerSecond),
            "hashes/sec", "SHA-256, 15 sec");
        resultRow("Disk write", String.format(Locale.ROOT, "%.1f", diskWriteMiBPerSecond),
            "MiB/sec", "256 MiB, includes force");
        resultRow("Disk read", String.format(Locale.ROOT, "%.1f", diskReadMiBPerSecond),
            "MiB/sec", "256 MiB; may be cached");
        resultRow("Git switch avg", String.format(Locale.ROOT, "%.3f", gitAverageSeconds),
            "sec/switch", String.format(Locale.ROOT, "24 switches; min %.3f / max %.3f",
                gitMinSeconds, gitMaxSeconds));
        resultRow("Total time", String.format(Locale.ROOT, "%.1f", totalSeconds),
            "sec", "includes setup and cleanup");
        System.out.println(line);
    }

    static void resultRow(String benchmark, String result, String unit, String conditions) {
        System.out.printf("| %-20s | %-12s | %-12s | %-43s |%n",
            benchmark, result, unit, conditions);
    }

    static void saveResults(double totalSeconds) throws IOException {
        Path resultsFile = workingDirectory().resolve("DesktopBench-results.csv");
        boolean writeHeader = !Files.exists(resultsFile) || Files.size(resultsFile) == 0;
        try (BufferedWriter writer = Files.newBufferedWriter(resultsFile, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND)) {
            if (writeHeader) {
                writer.write("timestamp_utc,machine_name,cpu_workers,cpu_sha256_hashes_per_second,"
                    + "disk_size_mib,disk_write_mib_per_second,disk_read_mib_per_second,"
                    + "git_switch_count,git_switch_avg_seconds,git_switch_min_seconds,"
                    + "git_switch_max_seconds,total_seconds");
                writer.newLine();
            }
            writer.write(String.format(Locale.ROOT,
                "%s,%s,%d,%.0f,256,%.1f,%.1f,24,%.3f,%.3f,%.3f,%.1f",
                Instant.now(), csvField(machineName()), cpuWorkerCount, cpuHashesPerSecond,
                diskWriteMiBPerSecond, diskReadMiBPerSecond, gitAverageSeconds, gitMinSeconds,
                gitMaxSeconds, totalSeconds));
            writer.newLine();
        }
        System.out.println("Results appended to: " + resultsFile.toAbsolutePath());
    }

    static Path workingDirectory() throws IOException {
        String sourceFile = System.getProperty("jdk.launcher.sourcefile");
        if (sourceFile != null && !sourceFile.trim().isEmpty()) {
            Path sourcePath = Paths.get(sourceFile).toAbsolutePath().normalize();
            Path sourceDirectory = sourcePath.getParent();
            if (sourceDirectory != null) return sourceDirectory;
        }
        return Paths.get("").toAbsolutePath().normalize();
    }

    static String machineName() {
        for (String variable : new String[] {"COMPUTERNAME", "HOSTNAME", "HOST"}) {
            String value = System.getenv(variable);
            if (value != null && !value.trim().isEmpty()) return value.trim();
        }

        Process process = null;
        try {
            process = new ProcessBuilder("hostname")
                .redirectError(ProcessBuilder.Redirect.DISCARD)
                .start();
            if (!process.waitFor(2, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                throw new IOException("hostname command timed out");
            }
            if (process.exitValue() != 0)
                throw new IOException("hostname command exited with status " + process.exitValue());
            String value = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            if (!value.isEmpty()) return value;
            throw new IOException("hostname command returned no name");
        } catch (IOException | InterruptedException e) {
            if (process != null && process.isAlive()) process.destroyForcibly();
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            System.err.println("Warning: unable to determine machine name; recording unknown: " + e.getMessage());
        }
        return "unknown";
    }

    static String csvField(String value) {
        return "\"" + value.replace("\"", "\"\"") + "\"";
    }

    static void shutdownCleanup() {
        if (cleanupComplete) return;
        Thread mainThread = benchmarkThread;
        if (mainThread != null && mainThread != Thread.currentThread()) {
            mainThread.interrupt();
            while (mainThread.isAlive() && !cleanupComplete) {
                long left = hardStopAt - System.nanoTime();
                if (left <= 0) break;
                try {
                    mainThread.join(Math.max(1, Math.min(1000,
                        TimeUnit.NANOSECONDS.toMillis(left))));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        cleanup();
    }

    static synchronized void cleanup() {
        if (cleanupComplete) return;
        cleanupStarted = true;
        Path dir = root;
        if (dir == null) {
            cleanupComplete = true;
            return;
        }
        try {
            stopGitProcess();
            Files.walkFileTree(dir, new SimpleFileVisitor<Path>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                    deleteIfPresent(file);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFileFailed(Path file, IOException error) throws IOException {
                    if (error instanceof NoSuchFileException) return FileVisitResult.CONTINUE;
                    throw error;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path directory, IOException error) throws IOException {
                    if (error != null && !(error instanceof NoSuchFileException)) throw error;
                    deleteIfPresent(directory);
                    return FileVisitResult.CONTINUE;
                }
            });
            cleanupComplete = true;
        } catch (IOException e) {
            System.err.println("Could not remove temporary data at " + dir + ": " + e);
        }
    }

    static void stopGitProcess() throws IOException {
        Process process = ACTIVE_GIT_PROCESS.get();
        if (process == null) return;
        process.destroyForcibly();
        try {
            if (!process.waitFor(2, TimeUnit.SECONDS))
                throw new IOException("Timed out stopping the active Git process");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while stopping the active Git process", e);
        }
        ACTIVE_GIT_PROCESS.compareAndSet(process, null);
    }

    static void deleteIfPresent(Path path) throws IOException {
        try {
            Files.deleteIfExists(path);
        } catch (NoSuchFileException ignored) {
        }
    }
}
