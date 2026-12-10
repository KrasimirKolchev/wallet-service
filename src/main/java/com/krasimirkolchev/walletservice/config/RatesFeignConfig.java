package com.krasimirkolchev.walletservice.config;

import com.krasimirkolchev.apicommon.security.ServiceTokenRequestInterceptor;
import feign.RequestInterceptor;
import org.springframework.context.annotation.Bean;
import org.springframework.security.oauth2.client.OAuth2AuthorizedClientService;
import org.springframework.security.oauth2.client.registration.ClientRegistrationRepository;

public class RatesFeignConfig {

    @Bean
    RequestInterceptor ratesAuthInterceptor(ClientRegistrationRepository registrationRepository,
                                            OAuth2AuthorizedClientService clientService) {
        return new ServiceTokenRequestInterceptor(
                registrationRepository,
                clientService,
                "rates-service",
                "wallet-service");
    }
}
