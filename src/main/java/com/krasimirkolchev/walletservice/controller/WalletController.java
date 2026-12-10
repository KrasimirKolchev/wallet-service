package com.krasimirkolchev.walletservice.controller;

import com.krasimirkolchev.walletservice.dto.*;
import com.krasimirkolchev.walletservice.service.WalletService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/wallet")
public class WalletController {
    private final WalletService walletService;

    @Autowired
    public WalletController(WalletService walletService) {
        this.walletService = walletService;
    }

    @GetMapping("/myWallet")
    public WalletResponse getWallets(@AuthenticationPrincipal Jwt jwt) {
        WalletResponse wallet = walletService.getUserWallet(jwt.getSubject());
        return wallet;
    }

    @PostMapping("/myWallet/addNewBalance")
    public WalletResponse addNewBalance(@AuthenticationPrincipal Jwt jwt,
                                        @RequestBody AddNewBalanceRequest addNewBalanceRequest) {
        WalletResponse walletResponse = walletService.addCurrency(jwt.getSubject(), addNewBalanceRequest);
        return walletResponse;
    }

    @PostMapping("/myWallet/walletOperation")
    public WalletResponse walletOperation(@AuthenticationPrincipal Jwt jwt,
                                          @RequestBody BalanceChangeRequest balanceChangeRequest) {
        WalletResponse walletResponse = walletService.walletOperation(jwt.getSubject(), balanceChangeRequest);
        return walletResponse;
    }

    @PostMapping("/myWallet/transfer")
    public WalletResponse transferWallet(@AuthenticationPrincipal Jwt jwt,
                                         @RequestBody TransferRequest transferRequest) {
        WalletResponse walletResponse = walletService.transfer(jwt.getSubject(), transferRequest);
        return walletResponse;
    }
}
