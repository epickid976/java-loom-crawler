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

public class Crawler {
    private final Duration timeout;

    public Crawler(Duration timeout) {
        this.timeout = timeout;
    }

    /** Breadth-first crawl starting at seed, up to maxDepth levels (0 = only seed). */
    public void crawlBreadthFirst(String seed, int maxDepth, Connection conn) throws Exception {
        // Loom-friendly: blocking HttpClient + virtual-thread-per-task executor
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var client = HttpClient.newBuilder()
                    .executor(executor)
                    .connectTimeout(timeout)
                    .followRedirects(HttpClient.Redirect.NORMAL)
                    .build();

            Queue<String> frontier = new ArrayDeque<>();
            Set<String> visited = ConcurrentHashMap.newKeySet();

            String normalizedSeed = normalizeUrl(seed);
            if (normalizedSeed == null) return;

            frontier.add(normalizedSeed);
            visited.add(normalizedSeed);

            for (int depth = 0; depth <= maxDepth; depth++) {
                int levelSize = frontier.size();
                if (levelSize == 0) break;

                // process one BFS level
                for (int i = 0; i < levelSize; i++) {
                    String url = frontier.poll();
                    if (url == null) continue;

                    // submit each fetch to a virtual thread
                    executor.submit(() -> {
                        try {
                            fetchParseStore(url, client, conn, (foundUrl) -> {
                                String norm = normalizeUrl(foundUrl);
                                if (norm != null && visited.add(norm)) {
                                    // Only enqueue for NEXT depth if we haven’t exceeded it
                                    // We can't directly add to frontier for this level; collect and add after level finishes.
                                    synchronized (frontier) {
                                        frontier.add(norm);
                                    }
                                }
                            });
                        } catch (Exception e) {
                            // keep crawling other pages
                        }
                    });
                }

                // Let all tasks submitted for this level complete before proceeding to the next depth.
                // newVirtualThreadPerTaskExecutor() doesn't give us a convenient await; do a cheap barrier:
                executor.shutdown();
                // Re-open a new executor for the next level (simple and clear)
                if (depth < maxDepth) {
                    // Wait for current tasks to finish
                    while (!executor.isTerminated()) {
                        Thread.sleep(5);
                    }
                }
            }
        }
    }

    /** Fetches a page, parses title/text/links, stores into DB, and passes discovered links to the consumer. */
    private void fetchParseStore(String url,
                                 HttpClient client,
                                 Connection conn,
                                 java.util.function.Consumer<String> onLinkFound) throws Exception {

        var req = HttpRequest.newBuilder(URI.create(url))
                .GET()
                .timeout(timeout)
                .header("User-Agent", "loom-crawler/0.1 (+https://example.org)")
                .build();

        var resp = client.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() / 100 != 2) {
            return; // skip non-2xx
        }

        String html = resp.body();
        Document doc = Jsoup.parse(html, url);
        String title = doc.title();
        String text = doc.text();
        int wordCount = text.isEmpty() ? 0 : text.split("\\s+").length;

        // Store/Upsert
        Database.upsertPage(conn, url, title, wordCount);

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
}