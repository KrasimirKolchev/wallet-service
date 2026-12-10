package com.krasimirkolchev.walletservice.service;

import com.krasimirkolchev.apicommon.dto.BatchConversionRequest;
import com.krasimirkolchev.apicommon.dto.ConversionRequest;
import com.krasimirkolchev.apicommon.dto.ConversionResponse;
import com.krasimirkolchev.apicommon.security.ServiceTokenRequestInterceptor;
import com.krasimirkolchev.walletservice.config.RatesFeignConfig;
import jakarta.validation.Valid;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;

import java.util.List;

@FeignClient(name = "rates-service", configuration = RatesFeignConfig.class)
public interface RatesServiceClient {

    @PostMapping("/api/rates/convert")
    ConversionResponse convert(@Valid @RequestBody ConversionRequest conversionRequest,
                               @RequestParam(required = false) String provider);

    @PostMapping("/api/rates/batchConvert")
    List<ConversionResponse> batchConvert(@Valid @RequestBody BatchConversionRequest batchConversionRequest
//            , @RequestParam(required = false) String provider
    );
}
