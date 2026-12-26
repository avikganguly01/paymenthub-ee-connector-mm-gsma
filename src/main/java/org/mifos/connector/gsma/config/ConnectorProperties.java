package org.mifos.connector.gsma.config;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * The {@code camel.*} settings. The names stay, because deployments set them.
 *
 * @param host
 *            the address of this connector, which the provider is told for its callbacks
 * @param disableSsl
 *            when true, no certificate is checked on calls to channel
 */
@Validated
@ConfigurationProperties(prefix = "camel")
public record ConnectorProperties(@NotBlank String host, @NotNull Boolean disableSsl) {

    public ConnectorProperties {
        // the callback paths are added to it, and the provider knows no address with //
        host = host == null ? null : host.replaceFirst("/$", "");
    }
}
