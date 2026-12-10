package com.krasimirkolchev.walletservice.service;

import com.krasimirkolchev.apicommon.dto.BatchConversionRequest;
import com.krasimirkolchev.apicommon.dto.ConversionRequest;
import com.krasimirkolchev.apicommon.dto.ConversionResponse;
import com.krasimirkolchev.walletservice.exception.RatesUnavailableException;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class RatesServiceImpl {
    private final RatesServiceClient ratesServiceClient;

    @Autowired
    public RatesServiceImpl(RatesServiceClient ratesServiceClient) {
        this.ratesServiceClient = ratesServiceClient;
    }

    @CircuitBreaker(name = "ratesService", fallbackMethod = "fallbackConvert")
    @Retry(name = "ratesService")
    public ConversionResponse convert(ConversionRequest conversionRequest, String provider) {

        ConversionResponse response = ratesServiceClient.convert(conversionRequest, provider);

        return response;
    }

    @CircuitBreaker(name = "ratesService", fallbackMethod = "fallbackBatchConvert")
    @Retry(name = "ratesService")
    public List<ConversionResponse> batchConvert(BatchConversionRequest batchConversionRequest) {
        List<ConversionResponse> response = ratesServiceClient.batchConvert(batchConversionRequest);

        return response;
    }

    public ConversionResponse fallbackConvert(ConversionRequest conversionRequest,
                                              String provider,
                                              RuntimeException exception) {
        throw new RatesUnavailableException(provider, exception);
    }

    public List<ConversionResponse> fallbackBatchConvert(BatchConversionRequest batchConversionRequest,
                                                         RuntimeException exception) {
        throw new RatesUnavailableException(exception);
    }
}
