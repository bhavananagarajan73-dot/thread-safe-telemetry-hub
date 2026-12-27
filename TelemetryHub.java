import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

public class TelemetryHubStarter {

    private static final Path DATA_DIR = Paths.get("starter/data/2026-11-21");
    private static final int RUNS = 10;

    // Shared mutable state for Step 3 (broken version)
    private static int brokenTotalCount = 0;

    public static void main(String[] args) throws IOException, InterruptedException {
        List<Path> files;
        try (Stream<Path> stream = Files.list(DATA_DIR)) {
            files = stream.filter(Files::isRegularFile).sorted().toList();
        }

        // Step 2: Single-thread baseline
        int singleThreadCount = runSingleThreaded(files);
        System.out.println("Single-thread baseline count: " + singleThreadCount);
        System.out.println("--------------------------------------------------");

        // Step 3 & 4: Broken multi-thread version (10 runs)
        System.out.println("Broken multi-thread (shared int) - 10 runs:");
        for (int i = 1; i <= RUNS; i++) {
            int count = runBrokenMultiThreaded(files);
            String status = (count == singleThreadCount) ? "MATCH" : "DRIFT (" + (count - singleThreadCount) + ")";
            System.out.printf("Run %2d: %d [%s]%n", i, count, status);
        }
        System.out.println("--------------------------------------------------");

        // Step 5: Fixed thread-safe version (10 runs)
        System.out.println("Fixed multi-thread (AtomicInteger + ConcurrentHashMap) - 10 runs:");
        for (int i = 1; i <= RUNS; i++) {
            Result result = runFixedMultiThreaded(files);
            String status = (result.totalCount == singleThreadCount) ? "MATCH" : "DRIFT";
            System.out.printf("Run %2d: %d [%s] | Coolers: %s%n", i, result.totalCount, status, result.perCoolerCounts);
        }
    }

    // Step 2: Read all files sequentially
    private static int runSingleThreaded(List<Path> files) throws IOException {
        int count = 0;
        for (Path file : files) {
            try (Stream<String> lines = Files.lines(file)) {
                count += (int) lines.filter(line -> !line.isBlank()).count();
            }
        }
        return count;
    }

    // Step 3: Read files in parallel, incrementing a plain shared int (race condition)
    private static int runBrokenMultiThreaded(List<Path> files) throws InterruptedException {
        brokenTotalCount = 0;
        ExecutorService executor = Executors.newFixedThreadPool(files.size());

        for (Path file : files) {
            executor.submit(() -> {
                try (Stream<String> lines = Files.lines(file)) {
                    lines.filter(line -> !line.isBlank()).forEach(line -> {
                        // TODO: If the file has a header row, skip it here
                        brokenTotalCount++; // Non-atomic read-modify-write
                    });
                } catch (IOException e) {
                    e.printStackTrace();
                }
            });
        }

        executor.shutdown();
        executor.awaitTermination(1, TimeUnit.MINUTES);
        return brokenTotalCount;
    }

    // Step 5: Read files in parallel using AtomicInteger and ConcurrentHashMap
    private static Result runFixedMultiThreaded(List<Path> files) throws InterruptedException {
        AtomicInteger safeTotalCount = new AtomicInteger(0);
        ConcurrentHashMap<String, Integer> perCoolerCounts = new ConcurrentHashMap<>();
        ExecutorService executor = Executors.newFixedThreadPool(files.size());

        for (Path file : files) {
            executor.submit(() -> {
                try (Stream<String> lines = Files.lines(file)) {
                    lines.filter(line -> !line.isBlank()).forEach(line -> {
                        // TODO: Adjust delimiter (e.g., "," or "\t") to match your file format
                        String[] parts = line.split(",");
                        String coolerName = parts[0].trim();

                        safeTotalCount.incrementAndGet();
                        perCoolerCounts.merge(coolerName, 1, Integer::sum);
                    });
                } catch (IOException e) {
                    e.printStackTrace();
                }
            });
        }

        executor.shutdown();
        executor.awaitTermination(1, TimeUnit.MINUTES);
        return new Result(safeTotalCount.get(), perCoolerCounts);
    }

    private record Result(int totalCount, Map<String, Integer> perCoolerCounts) {}
}
