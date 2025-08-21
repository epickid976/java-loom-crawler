package org.example;

import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import org.example.crawl.Crawler;
import org.example.db.Database;

@Command(
        name = "loomcrawl",
        description = "Loom-powered web crawler",
        mixinStandardHelpOptions = true,
        version = "0.1",
        subcommands = { Crawl.class, Search.class, Bench.class, Tui.class}
)

public class Main implements Runnable {
    public static void main(String[] args) {
        int exit = new CommandLine(new Main())
                .setCaseInsensitiveEnumValuesAllowed(true)
                .execute(args);
        System.exit(exit);
    }

    @Override public void run() {
        // If no subcommand was provided, fall back to interactive prompts in the terminal
        int code = new org.example.cli.Interactive().start();
        if (code != 0) {
            // On non-zero, show usage for discoverability
            CommandLine.usage(this, System.out);
        }
    }


}

@Command(name = "crawl", description = "Crawl starting from a seed URL")
class Crawl implements Callable<Integer> {
    @Option(names = "--seed", required = true, description = "Seed URL, e.g. https://example.com")
    String seed;

    @Option(names = "--maxDepth", defaultValue = "1", description = "How many links to follow (default: ${DEFAULT-VALUE})")
    int maxDepth;

    @Option(names = "--timeoutSec", defaultValue = "10", description = "HTTP timeout seconds (default: ${DEFAULT-VALUE})")
    int timeoutSec;

    @Option(names = "--db", defaultValue = "jdbc:sqlite:crawl.db", description = "JDBC URL for storage (default: ${DEFAULT-VALUE})")
    String jdbcUrl;

    @Option(names = "--sameHost", description = "Restrict links to the seed's host")
    boolean sameHostOnly;

    @Option(names = "--maxPages", defaultValue = "1000", description = "Maximum number of pages to store (default: ${DEFAULT-VALUE})")
    int maxPages;

    @Option(names = "--concurrency", defaultValue = "200", description = "Max in-flight tasks (default: ${DEFAULT-VALUE})")
    int maxConcurrency;

    @Override public Integer call() throws Exception {
        System.out.printf("Crawling seed=%s depth=%d timeout=%ds db=%s%n", seed, maxDepth, timeoutSec, jdbcUrl);
        try (Connection conn = Database.open(jdbcUrl)) {
            Database.initializeSchema(conn);
            Crawler crawler = new Crawler(Duration.ofSeconds(timeoutSec));
            Crawler.Options options = new Crawler.Options();
            options.sameHostOnly = sameHostOnly;
            options.maxPages = maxPages;
            options.maxConcurrency = maxConcurrency;
            crawler.crawlBreadthFirst(seed, maxDepth, conn, options);
        }
        return 0;
    }
}

@Command(name = "search", description = "Query pages stored in the DB")
class Search implements Callable<Integer> {
    @Parameters(arity = "1", paramLabel = "KEYWORD", description = "Keyword to search")
    String keyword;

    @Option(names = "--db", defaultValue = "jdbc:sqlite:crawl.db", description = "JDBC URL for storage (default: ${DEFAULT-VALUE})")
    String jdbcUrl;

    @Override public Integer call() throws Exception {
        System.out.printf("Searching for '%s' in %s%n", keyword, jdbcUrl);
        try (Connection conn = Database.open(jdbcUrl)) {
            Database.initializeSchema(conn);
            List<Database.PageRow> rows = Database.search(conn, keyword);
            for (Database.PageRow row : rows) {
                System.out.printf("%6d  %s  [%s]%n", row.wordCount(), row.title(), row.url());
            }
        }
        return 0;
    }

}

@Command(name = "bench", description = "Benchmark Loom virtual threads vs fixed thread pool")
class Bench implements Callable<Integer> {
    @Option(names = "--seed", required = true, description = "Seed URL, e.g. https://example.com")
    String seed;

    @Option(names = "--maxDepth", defaultValue = "1", description = "Depth to crawl (default: ${DEFAULT-VALUE})")
    int maxDepth;

    @Option(names = "--timeoutSec", defaultValue = "10", description = "HTTP timeout seconds (default: ${DEFAULT-VALUE})")
    int timeoutSec;

    @Option(names = "--db", defaultValue = "jdbc:sqlite:bench.db", description = "JDBC URL for storage (default: ${DEFAULT-VALUE})")
    String jdbcUrl;

    @Option(names = "--poolSize", defaultValue = "200", description = "Fixed thread pool size for classic benchmark")
    int poolSize;

    @Override public Integer call() throws Exception {
        System.out.println("Benchmark starting...");
        long t0 = System.currentTimeMillis();
        try (Connection conn = Database.open(jdbcUrl)) {
            Database.initializeSchema(conn);

            // Classic fixed pool
            long c0 = System.currentTimeMillis();
            var classic = new Crawler(Duration.ofSeconds(timeoutSec));
            var optClassic = new Crawler.Options();
            optClassic.maxConcurrency = poolSize; // emulate via semaphore in crawler
            classic.crawlBreadthFirst(seed, maxDepth, conn, optClassic);
            long c1 = System.currentTimeMillis();

            // Loom virtual threads (high concurrency)
            long l0 = System.currentTimeMillis();
            var loom = new Crawler(Duration.ofSeconds(timeoutSec));
            var optLoom = new Crawler.Options();
            optLoom.maxConcurrency = Math.max(poolSize * 4, 500);
            loom.crawlBreadthFirst(seed, maxDepth, conn, optLoom);
            long l1 = System.currentTimeMillis();

            System.out.printf("Classic pool ~%d ms, Loom ~%d ms%n", (c1 - c0), (l1 - l0));
        }
        long t1 = System.currentTimeMillis();
        System.out.printf("Benchmark done in %d ms%n", (t1 - t0));
        return 0;
    }
}

@Command(name = "tui", description = "Launch a simple text UI for entering parameters")
class Tui implements Callable<Integer> {
    @Override public Integer call() throws Exception {
        new org.example.tui.TuiApp().start();
        return 0;
    }
}