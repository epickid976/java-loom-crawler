package org.example.db;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;

public class Database {
    public static Connection open(String jdbcUrl) throws SQLException {
        return DriverManager.getConnection(jdbcUrl);
    }

    public static void initializeSchema(Connection conn) throws SQLException {
        try (var st = conn.createStatement()) {
            st.executeUpdate("""
                CREATE TABLE IF NOT EXISTS pages (
                  url TEXT PRIMARY KEY,
                  title TEXT,
                  word_count INTEGER,
                  fetched_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """);
        }
    }

    public static void upsertPage(Connection conn, String url, String title, int wordCount) throws SQLException {
        try (var ps = conn.prepareStatement("""
            INSERT INTO pages(url, title, word_count) VALUES(?, ?, ?)
            ON CONFLICT(url) DO UPDATE SET title=excluded.title, word_count=excluded.word_count
        """)) {
            ps.setString(1, url);
            ps.setString(2, title);
            ps.setInt(3, wordCount);
            ps.executeUpdate();
        }
    }

    // already used by your Search command:
    public record PageRow(String url, String title, int wordCount) {}

    public static List<PageRow> search(Connection conn, String keyword) throws SQLException {
        String like = "%" + keyword.toLowerCase() + "%";
        try (var ps = conn.prepareStatement("""
            SELECT url, title, word_count
            FROM pages
            WHERE lower(title) LIKE ? OR lower(url) LIKE ?
            ORDER BY word_count DESC
            LIMIT 50
        """)) {
            ps.setString(1, like);
            ps.setString(2, like);
            var rs = ps.executeQuery();
            List<PageRow> out = new ArrayList<>();
            while (rs.next()) {
                out.add(new PageRow(rs.getString(1), rs.getString(2), rs.getInt(3)));
            }
            return out;
        }
    }
}