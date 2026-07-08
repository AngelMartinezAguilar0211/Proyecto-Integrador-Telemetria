import time
import threading

class InMemoryCache:
    def __init__(self):
        self._cache = {}
        self._lock = threading.Lock()
        self._hits = 0
        self._misses = 0

    def get(self, key: str):
        """
        Retrieves a value from the cache if not expired.
        Evicts the key if it has expired.
        """
        with self._lock:
            if key in self._cache:
                value, expires_at = self._cache[key]
                if time.time() < expires_at:
                    self._hits += 1
                    return value
                else:
                    # Eviction on read
                    del self._cache[key]
            self._misses += 1
            return None

    def set(self, key: str, value, ttl_seconds: int):
        """
        Sets a value in the cache with a specified TTL.
        """
        with self._lock:
            expires_at = time.time() + ttl_seconds
            self._cache[key] = (value, expires_at)

    def clear(self):
        """
        Clears the entire cache and resets metrics.
        """
        with self._lock:
            self._cache.clear()
            self._hits = 0
            self._misses = 0

    def clear_prefix(self, prefix: str):
        """
        Invalidates keys that start with the specified prefix (e.g. for a tenant).
        """
        with self._lock:
            keys_to_delete = [k for k in self._cache.keys() if k.startswith(prefix)]
            for k in keys_to_delete:
                del self._cache[k]

    @property
    def metrics(self) -> dict:
        """
        Returns cache performance metrics under lock.
        """
        with self._lock:
            # Clean expired keys before returning metrics to represent actual state
            now = time.time()
            expired_keys = [k for k, (_, exp) in self._cache.items() if now >= exp]
            for k in expired_keys:
                del self._cache[k]

            total = self._hits + self._misses
            hit_rate = (self._hits / total) if total > 0 else 0.0
            return {
                "hits": self._hits,
                "misses": self._misses,
                "hit_rate": hit_rate,
                "size": len(self._cache)
            }

# Global cache instance
cache = InMemoryCache()
