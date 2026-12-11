package com.webcrawler.loader;

public interface PageLoader {

    LoadResult loadWithMetadata(String url) throws PageLoadException;

    default String load(String url) throws PageLoadException {
        return loadWithMetadata(url).html();
    }

    LoadResult loadRobotsTxt(String hostRootUrl) throws PageLoadException;

    default boolean isCached(String url) {
        return false;
    }

    default boolean isRobotsTxtCached(String hostRootUrl) {
        return false;
    }
}
