package org.example.crawl;

import org.example.db.Database;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.select.Elements;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Queue;
import java.util.Set;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
public class Crawler {
    private final Duration timeout;

    public Crawler(Duration timeout) {
        this.timeout = timeout;
    }

    public static class Options {
        public boolean sameHostOnly = false;
        public int maxPages = Integer.MAX_VALUE;
        public int maxConcurrency = 200; // cap in-flight tasks
        public long maxBytes = 2_000_000; // 2MB body cap (heuristic via Content-Length)
    }

    /** Breadth-first crawl starting at seed, up to maxDepth levels (0 = only seed). */
    public void crawlBreadthFirst(String seed, int maxDepth, Connection conn) throws Exception {
        crawlBreadthFirst(seed, maxDepth, conn, new Options());
    }

    /** Breadth-first crawl with options. */
    public void crawlBreadthFirst(String seed, int maxDepth, Connection conn, Options options) throws Exception {
        var client = HttpClient.newBuilder()
                .connectTimeout(timeout)
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();

        Queue<String> frontier = new ArrayDeque<>();
        Set<String> visited = ConcurrentHashMap.newKeySet();
        AtomicInteger pagesStored = new AtomicInteger(0);

        String normalizedSeed = normalizeUrl(seed);
        if (normalizedSeed == null) return;

        frontier.add(normalizedSeed);
        visited.add(normalizedSeed);
        String seedHost = hostOf(normalizedSeed);

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Semaphore concurrencyGate = new Semaphore(Math.max(1, options.maxConcurrency));
            for (int depth = 0; depth <= maxDepth; depth++) {
                if (frontier.isEmpty()) break;

                var nextFrontier = new ConcurrentLinkedQueue<String>();
                int levelSize = frontier.size();
                List<Future<?>> futures = new ArrayList<>(levelSize);

                for (int i = 0; i < levelSize; i++) {
                    String url = frontier.poll();
                    if (url == null) continue;

                    int finalDepth = depth;
                    futures.add(executor.submit(() -> {
                        try {
                            // Respect maxPages budget
                            if (pagesStored.get() >= options.maxPages) return;

                            concurrencyGate.acquire();
                            try {
                                fetchParseStore(url, client, conn, options, foundUrl -> {
                                    if (finalDepth >= maxDepth) return;
                                    String norm = normalizeUrl(foundUrl);
                                    if (norm == null) return;
                                    if (options.sameHostOnly && !hostEquals(seedHost, hostOf(norm))) return;
                                    if (visited.add(norm)) {
                                        nextFrontier.add(norm);
                                    }
                                }, pagesStored);
                            } finally {
                                concurrencyGate.release();
                            }
                        } catch (Exception ignored) { /* swallow per-page errors */ }
                    }));
                }

                // barrier: wait for all tasks in this level
                for (Future<?> f : futures) {
                    try { f.get(); } catch (ExecutionException | InterruptedException ignored) { }
                }

                frontier = new ArrayDeque<>(nextFrontier);
                // Observability: simple level summary
                System.out.printf("Depth %d complete. Visited=%d, Next=%d%n", depth, pagesStored.get(), frontier.size());
                if (pagesStored.get() >= options.maxPages) break;
            }
        }
    }

    /** Fetches a page, parses title/text/links, stores into DB, and passes discovered links to the consumer. */
    private void fetchParseStore(String url,
                                 HttpClient client,
                                 Connection conn,
                                 Options options,
                                 java.util.function.Consumer<String> onLinkFound,
                                 AtomicInteger pagesStored) throws Exception {

        var req = HttpRequest.newBuilder(URI.create(url))
                .GET()
                .timeout(timeout)
                .header("User-Agent", "loom-crawler/0.1 (+https://example.org)")
                .build();

        var resp = client.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() / 100 != 2) {
            return; // skip non-2xx
        }
        // Content-type filter
        String contentType = resp.headers().firstValue("content-type").orElse("").toLowerCase();
        if (!contentType.contains("text/html")) return;
        // Simple size guard based on Content-Length
        long contentLength = resp.headers().firstValueAsLong("content-length").orElse(-1);
        if (contentLength > 0 && contentLength > options.maxBytes) return;

        String html = resp.body();
        Document doc = Jsoup.parse(html, url);
        String title = doc.title();
        String text = doc.text();
        int wordCount = text.isEmpty() ? 0 : text.split("\\s+").length;

        // Print a concise line per successfully fetched page
        System.out.printf("Fetched: %s [%s] (%d words)%n", title, url, wordCount);

        // Store/Upsert
        Database.upsertPage(conn, url, title, text, wordCount);
        pagesStored.incrementAndGet();

        // Discover links
        Elements anchors = doc.select("a[href]");
        anchors.forEach(a -> {
            String href = a.attr("abs:href"); // resolve relative → absolute
            if (href != null && !href.isBlank()) {
                onLinkFound.accept(href);
            }
        });
    }

    /** Normalize URL (basic): drop fragments, trim, ensure scheme present. Returns null if invalid. */
    private String normalizeUrl(String raw) {
        try {
            if (raw == null) return null;
            var uri = URI.create(raw.trim());
            if (uri.getScheme() == null) return null; // skip mailto:, javascript:, or schemeless
            // Drop fragments, keep path/query
            var clean = new URI(
                    uri.getScheme(),
                    uri.getUserInfo(),
                    uri.getHost(),
                    uri.getPort(),
                    uri.getPath(),
                    uri.getQuery(),
                    null);
            return clean.toString();
        } catch (Exception e) {
            return null;
        }
    }

    private static String hostOf(String url) {
        try { return URI.create(url).getHost(); } catch (Exception e) { return null; }
    }

    private static boolean hostEquals(String a, String b) {
        if (a == null || b == null) return false;
        return a.equalsIgnoreCase(b);
    }
}