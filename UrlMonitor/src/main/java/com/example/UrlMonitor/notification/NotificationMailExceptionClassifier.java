package com.example.UrlMonitor.notification;

import jakarta.mail.Address;
import jakarta.mail.MessagingException;
import jakarta.mail.SendFailedException;
import jakarta.mail.internet.AddressException;
import org.springframework.mail.MailAuthenticationException;
import org.springframework.mail.MailParseException;
import org.springframework.mail.MailPreparationException;
import org.springframework.mail.MailSendException;

import javax.net.ssl.SSLException;
import java.io.IOException;
import java.lang.reflect.Method;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Queue;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Classifies mail transport failures across {@code Throwable.getCause()},
 * {@link MailSendException#getMessageExceptions()}, and {@link MessagingException#getNextException()}
 * with cycle-safe traversal.
 *
 * <p>Angus Mail transport classes are runtime-scoped under {@code spring-boot-starter-mail},
 * so SMTP return codes and {@code MailConnectException} are inspected via class-hierarchy/method
 * lookup without introducing compile-time dependencies in {@code pom.xml}.
 */
public final class NotificationMailExceptionClassifier {

    private static final Pattern TRANSIENT_AUTH_CODE_PATTERN = Pattern.compile("\\b(421|454)\\b");

    private static final Set<String> SMTP_RETURN_CODE_EXCEPTION_NAMES = Set.of(
            "org.eclipse.angus.mail.smtp.SMTPAddressFailedException",
            "org.eclipse.angus.mail.smtp.SMTPSendFailedException",
            "org.eclipse.angus.mail.smtp.SMTPSenderFailedException",
            "com.sun.mail.smtp.SMTPAddressFailedException",
            "com.sun.mail.smtp.SMTPSendFailedException",
            "com.sun.mail.smtp.SMTPSenderFailedException"
    );

    private static final Set<String> MAIL_CONNECT_EXCEPTION_NAMES = Set.of(
            "org.eclipse.angus.mail.util.MailConnectException",
            "com.sun.mail.util.MailConnectException"
    );

    private NotificationMailExceptionClassifier() {
    }

    public enum FailureKind {
        TRANSIENT,
        PERMANENT
    }

    public record Classification(FailureKind kind, String reasonCode) {
    }

    public static Classification classify(Throwable root) {
        if (root == null) {
            return new Classification(FailureKind.TRANSIENT, "mail_transient_error");
        }

        Queue<Throwable> queue = new ArrayDeque<>();
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        enqueue(queue, visited, root);

        String transientReason = null;
        String permanentReason = null;

        while (!queue.isEmpty()) {
            Throwable current = queue.poll();

            if (current instanceof MailParseException
                    || current instanceof MailPreparationException
                    || current instanceof AddressException) {
                return new Classification(FailureKind.PERMANENT, "mail_permanent_error");
            }
            if (current instanceof IllegalArgumentException) {
                return new Classification(FailureKind.PERMANENT, "mail_invalid_argument");
            }
            if (current instanceof MailAuthenticationException authEx) {
                if (isTransientAuthFailure(authEx)) {
                    transientReason = firstNonNull(transientReason, "mail_transient_auth");
                } else {
                    return new Classification(FailureKind.PERMANENT, "mail_auth_failed");
                }
            }

            Integer smtpCode = extractSmtpReturnCode(current);
            if (smtpCode != null) {
                if (smtpCode >= 500 && smtpCode < 600) {
                    return new Classification(FailureKind.PERMANENT, "smtp_5xx");
                }
                if (smtpCode >= 400 && smtpCode < 500) {
                    transientReason = firstNonNull(transientReason, "smtp_4xx");
                }
            } else if (current instanceof SendFailedException sendFailedEx) {
                Address[] invalid = sendFailedEx.getInvalidAddresses();
                Address[] validUnsent = sendFailedEx.getValidUnsentAddresses();
                if (invalid != null && invalid.length > 0 && (validUnsent == null || validUnsent.length == 0)) {
                    permanentReason = firstNonNull(permanentReason, "invalid_recipient");
                }
            }

            if (isInstanceOfNamedClass(current, MAIL_CONNECT_EXCEPTION_NAMES)) {
                transientReason = firstNonNull(transientReason, "mail_connect_error");
            } else if (current instanceof SocketTimeoutException) {
                transientReason = firstNonNull(transientReason, "mail_timeout");
            } else if (current instanceof ConnectException
                    || current instanceof UnknownHostException
                    || current instanceof SSLException
                    || current instanceof IOException) {
                transientReason = firstNonNull(transientReason, "mail_network_error");
            }

            enqueue(queue, visited, current.getCause());
            if (current instanceof MailSendException mailSendEx) {
                for (Exception nested : mailSendEx.getMessageExceptions()) {
                    enqueue(queue, visited, nested);
                }
            }
            if (current instanceof MessagingException messagingEx) {
                enqueue(queue, visited, messagingEx.getNextException());
            }
        }

        if (transientReason != null) {
            return new Classification(FailureKind.TRANSIENT, transientReason);
        }
        if (permanentReason != null) {
            return new Classification(FailureKind.PERMANENT, permanentReason);
        }
        return new Classification(FailureKind.TRANSIENT, "mail_transient_error");
    }

    private static void enqueue(Queue<Throwable> queue, Set<Throwable> visited, Throwable candidate) {
        if (candidate != null && visited.add(candidate)) {
            queue.add(candidate);
        }
    }

    private static Integer extractSmtpReturnCode(Throwable throwable) {
        if (!isInstanceOfNamedClass(throwable, SMTP_RETURN_CODE_EXCEPTION_NAMES)) {
            return null;
        }
        try {
            Method method = throwable.getClass().getMethod("getReturnCode");
            Object result = method.invoke(throwable);
            if (result instanceof Integer code) {
                return code;
            }
        } catch (ReflectiveOperationException ignored) {
            return null;
        }
        return null;
    }

    private static boolean isInstanceOfNamedClass(Throwable throwable, Set<String> classNames) {
        for (Class<?> c = throwable.getClass(); c != null; c = c.getSuperclass()) {
            if (classNames.contains(c.getName())) {
                return true;
            }
        }
        return false;
    }

    private static boolean isTransientAuthFailure(MailAuthenticationException authEx) {
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        Queue<Throwable> queue = new ArrayDeque<>();
        enqueue(queue, visited, authEx);
        while (!queue.isEmpty()) {
            Throwable current = queue.poll();
            String msg = current.getMessage();
            if (msg != null && TRANSIENT_AUTH_CODE_PATTERN.matcher(msg).find()) {
                return true;
            }
            enqueue(queue, visited, current.getCause());
            if (current instanceof MessagingException messagingEx) {
                enqueue(queue, visited, messagingEx.getNextException());
            }
        }
        return false;
    }

    private static String firstNonNull(String existing, String candidate) {
        return existing != null ? existing : candidate;
    }
}
