package com.example.UrlMonitor.auth;

import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.security.SecureRandom;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Redis-backed single-use email verification token store using a CSPRNG token and TTL.
 *
 * <p>Key format: {@code auth:email-verification:<token>} -> {@code <userId>}
 */
@Component
@Profile("!test")
public class RedisEmailVerificationTokenStore implements EmailVerificationTokenStore {

    public static final String KEY_PREFIX = "auth:email-verification:";
    public static final String USER_KEY_PREFIX = "auth:email-verification:user:";
    private static final int TOKEN_BYTE_LENGTH = 32;
    static final DefaultRedisScript<String> SWAP_USER_TOKEN_SCRIPT = new DefaultRedisScript<>(
            "local prev = redis.call('GET', KEYS[1]) "
                    + "if prev then "
                    + "  local trimmed = string.gsub(prev, '^%s*(.-)%s*$', '%1') "
                    + "  if trimmed ~= '' then redis.call('DEL', ARGV[3] .. trimmed) end "
                    + "end "
                    + "redis.call('SET', KEYS[2], ARGV[1], 'PX', ARGV[4]) "
                    + "redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[4]) "
                    + "return prev",
            String.class);

    private final StringRedisTemplate redisTemplate;
    private final SecureRandom secureRandom = new SecureRandom();

    public RedisEmailVerificationTokenStore(StringRedisTemplate redisTemplate) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate, "redisTemplate must not be null");
    }

    @Override
    public String createToken(UUID userId, Duration ttl) {
        Objects.requireNonNull(userId, "userId must not be null");
        if (ttl == null || ttl.isNegative() || ttl.isZero()) {
            throw new IllegalArgumentException("Email verification TTL must be positive");
        }
        String userKey = USER_KEY_PREFIX + userId;
        byte[] randomBytes = new byte[TOKEN_BYTE_LENGTH];
        secureRandom.nextBytes(randomBytes);
        String token = Base64.getUrlEncoder().withoutPadding().encodeToString(randomBytes);
        String key = KEY_PREFIX + token;
        String ttlMillis = String.valueOf(Math.max(1L, ttl.toMillis()));
        redisTemplate.execute(
                SWAP_USER_TOKEN_SCRIPT,
                List.of(userKey, key),
                userId.toString(),
                token,
                KEY_PREFIX,
                ttlMillis);
        return token;
    }

    @Override
    public Optional<UUID> consumeToken(String token) {
        if (token == null || token.isBlank()) {
            return Optional.empty();
        }
        String key = KEY_PREFIX + token.trim();
        String userIdRaw = redisTemplate.opsForValue().getAndDelete(key);
        if (userIdRaw == null || userIdRaw.isBlank()) {
            return Optional.empty();
        }
        try {
            return Optional.of(UUID.fromString(userIdRaw.trim()));
        } catch (IllegalArgumentException ex) {
            return Optional.empty();
        }
    }

    @Override
    public void revokeTokensForUser(UUID userId) {
        if (userId == null) {
            return;
        }
        String userKey = USER_KEY_PREFIX + userId;
        String previousToken = redisTemplate.opsForValue().getAndDelete(userKey);
        if (previousToken != null && !previousToken.isBlank()) {
            redisTemplate.delete(KEY_PREFIX + previousToken.trim());
        }
    }
}
