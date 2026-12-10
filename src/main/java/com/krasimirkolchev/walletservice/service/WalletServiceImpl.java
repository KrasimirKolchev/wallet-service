package com.krasimirkolchev.walletservice.service;

import com.krasimirkolchev.apicommon.dto.BatchConversionRequest;
import com.krasimirkolchev.apicommon.event.TradeEvent;
import com.krasimirkolchev.apicommon.dto.ConversionRequest;
import com.krasimirkolchev.apicommon.dto.ConversionResponse;
import com.krasimirkolchev.apicommon.event.UserEvent;
import com.krasimirkolchev.walletservice.dto.*;
import com.krasimirkolchev.walletservice.enums.ReservationStatus;
import com.krasimirkolchev.walletservice.exception.*;
import com.krasimirkolchev.walletservice.persistence.*;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.*;

import static com.krasimirkolchev.walletservice.enums.ReservationFailureReason.*;

@Slf4j
@Service
public class WalletServiceImpl implements WalletService {
    private final int scale;
    private final WalletRepository walletRepository;
    private final RatesServiceImpl ratesService;
    private final ReservationRepository reservationRepository;
    private final ReservationStateMachine reservationStateMachine;

    @Autowired
    public WalletServiceImpl(
            @Value("${conversion.scale}") int scale,
            WalletRepository walletRepository,
            RatesServiceImpl ratesService,
            ReservationRepository reservationRepository,
            ReservationStateMachine reservationStateMachine) {
        this.scale = scale;
        this.walletRepository = walletRepository;
        this.ratesService = ratesService;
        this.reservationRepository = reservationRepository;
        this.reservationStateMachine = reservationStateMachine;
    }

    @Override
    @Transactional
    public void createWallet(UserEvent event) {
        if (walletRepository.existsByKeycloakIdAndDisabledFalse(event.keycloakId())) {
            log.info("Wallet already exist for userId:{}", event.keycloakId());
            return;
        }

        if (walletRepository.existsByKeycloakIdAndDisabledTrue(event.keycloakId())) {
            log.info("Wallet for userId:{} is disabled", event.keycloakId());
            return;
        }

        String defaultCurrency = "USD";

        Wallet wallet = new Wallet(event.keycloakId(), defaultCurrency, new LinkedHashMap<>());

        Balance balance = new Balance(defaultCurrency, BigDecimal.ZERO, BigDecimal.ZERO);

        wallet.getBalances().put(defaultCurrency, balance);

        Wallet entity = walletRepository.saveAndFlush(wallet);
        log.info("Wallet created for user with keycloakId:{}, walletId:{}", wallet.getKeycloakId(), entity.getWalletId());
    }

    @Override
    @Transactional
    public WalletResponse addCurrency(String keycloakId, AddNewBalanceRequest request) {
        Wallet wallet = getWallet(keycloakId);

        if (wallet.getBalances().containsKey(request.currency())) {
            throw new IllegalArgumentException("Currency already exists");
        }

        Balance balance = new Balance(request.currency(), BigDecimal.ZERO, BigDecimal.ZERO);

        wallet.getBalances().put(request.currency(), balance);
        Wallet entity = walletRepository.saveAndFlush(wallet);
        log.info("Added currency:{} to wallet:{}", balance.getCurrency(), entity.getWalletId());
        return getWalletResponse(entity);
    }

    @Override
    @Transactional
    public WalletResponse getUserWallet(String keycloakId) {
        Wallet wallet = getWallet(keycloakId);

        WalletResponse walletResponse = getWalletResponse(wallet);

        return walletResponse;
    }

    @Override
    @Transactional
    public WalletResponse walletOperation(String keycloakId, BalanceChangeRequest request) {
        Wallet wallet = getWallet(keycloakId);

        for (BalanceChange change : request.balanceChanges()) {
            validateAmount(change.amount());

            BigDecimal amount = normalize(change.amount());

            switch (change.transactionType()) {
                case CREDIT -> {
                    Balance balance = getBalanceOrCreate(wallet, change.currency());
                    balance.setQuantity(balance.getQuantity().add(amount));
                    balance.setUpdatedAt(Instant.now());
                }
                case DEBIT -> {
                    Balance balance = getBalanceOrThrow(wallet, change.currency());
                    if (balance.getQuantity().compareTo(amount) < 0) {
                        throw new IllegalArgumentException("Insufficient balance");
                    }
                    balance.setQuantity(balance.getQuantity().subtract(amount));
                    balance.setUpdatedAt(Instant.now());
                }
            }
        }
        wallet.setUpdatedAt(Instant.now());
        Wallet updated = walletRepository.saveAndFlush(wallet);

        return getWalletResponse(updated);
    }

    @Override
    @Transactional
    public WalletResponse transfer(String keycloakId, TransferRequest request) {
        validateAmount(request.amount());
        Wallet wallet = getWallet(keycloakId);

        Balance from = getBalanceOrThrow(wallet, request.currencyFrom());
        Balance to = getBalanceOrCreate(wallet, request.currencyTo());

        BigDecimal amount = normalize(request.amount());

        if (from.getQuantity().compareTo(amount) < 0) {
            throw new IllegalStateException("Insufficient funds");
        }

        ConversionResponse conversionResponse =
                ratesService.convert(
                        new ConversionRequest(
                                request.currencyFrom(),
                                request.currencyTo(),
                                request.amount()),
                        "cmc");

        BigDecimal convertedAmount = normalize(conversionResponse.outputAmount());

        from.setQuantity(from.getQuantity().subtract(amount));
        from.setUpdatedAt(Instant.now());
        to.setQuantity(to.getQuantity().add(convertedAmount));
        to.setUpdatedAt(Instant.now());
        wallet.setUpdatedAt(Instant.now());

        Wallet updated = walletRepository.saveAndFlush(wallet);

        return getWalletResponse(updated);
    }

    @Override
    @Transactional
    public void disableWallet(String keycloakId) {
        Optional<Wallet> walletOpt = walletRepository.findByKeycloakId(keycloakId);

        if (walletOpt.isEmpty()) {
            log.warn("No wallet found for user with keycloakId:{} while processing user deletion. Nothing to disable",
                    keycloakId);
            return;
        }

        Wallet wallet = walletOpt.get();

        if (wallet.isDisabled()) {
            log.info("Wallet already disabled for user with keycloakId:{}", keycloakId);
            return;
        }

        wallet.setDisabled(true);
        wallet.setUpdatedAt(Instant.now());
        walletRepository.saveAndFlush(wallet);

        log.info("Disabled wallet for user with keycloakId:{}, walletId:{}", keycloakId, wallet.getWalletId());
    }

    @Override
    @Transactional
    public ReservationResult reserve(String keycloakId, TradeEvent tradeEvent) {
        if (tradeEvent.getQuantity() == null || tradeEvent.getQuantity().signum() <= 0) {
            return ReservationResult.rejected(INVALID_AMOUNT, "Amount must be positive");
        }

        Optional<Wallet> walletOpt = walletRepository.findByKeycloakIdAndDisabledFalse(keycloakId);
        if (walletOpt.isEmpty()) {
            return ReservationResult.rejected(WALLET_NOT_FOUND, "Wallet not found or disabled");
        }

        Wallet wallet = walletOpt.get();

        Optional<Reservation> existing = reservationRepository.findBySagaId(tradeEvent.getSagaId());
        if (existing.isPresent()) {
            return existing.get().getStatus() == ReservationStatus.ACTIVE
                    ? ReservationResult.ok()
                    : ReservationResult.rejected(ALREADY_PROCESSED, "Reservation is " + existing.get().getStatus());
        }

        Balance balance = wallet.getBalances().get(tradeEvent.getFromCurrency());

        if (balance == null) {
            return ReservationResult.rejected(BALANCE_NOT_FOUND,
                    "No " + tradeEvent.getFromCurrency() + " balance in wallet");
        }

        BigDecimal quantity = normalize(tradeEvent.getQuantity());

        if (balance.getQuantity().compareTo(quantity) < 0) {
            return ReservationResult.rejected(INSUFFICIENT_FUNDS,
                    "Insufficient " + tradeEvent.getFromCurrency() + " balance");
        }

        Reservation reservation = new Reservation(
                tradeEvent.getSagaId(),
                keycloakId,
                tradeEvent.getFromCurrency(),
                quantity,
                quantity,
                ReservationStatus.ACTIVE,
                Instant.now(),
                Instant.now());

        balance.setQuantity(balance.getQuantity().subtract(quantity));
        balance.setLockedQty(balance.getLockedQty().add(quantity));
        balance.setUpdatedAt(Instant.now());

        reservationRepository.saveAndFlush(reservation);
        wallet.setUpdatedAt(Instant.now());
        walletRepository.saveAndFlush(wallet);
        log.info("Reserve funds for wallet:{}, reservation:{} saga:{} event:{}",
                wallet.getWalletId(),
                reservation.getId(),
                tradeEvent.getSagaId(),
                tradeEvent.getEventId());
        return ReservationResult.ok();
    }

    @Override
    @Transactional
    public boolean confirm(String keycloakId, TradeEvent tradeEvent) {
        validateAmount(tradeEvent.getQuantity());
        Wallet wallet = getWallet(keycloakId);
        Reservation reservation = getReservation(tradeEvent);

        if (!reservation.getKeycloakId().equals(keycloakId)) {
            throw new IllegalStateException("Reservation does not belong to user:" + keycloakId);
        }

        if (reservation.getStatus() == ReservationStatus.CONFIRMED) {
            return false;
        }

        Balance balanceFrom = getBalanceOrThrow(wallet, tradeEvent.getFromCurrency());
        Balance balanceTo = getBalanceOrCreate(wallet, tradeEvent.getToCurrency());

        BigDecimal spent = normalize(tradeEvent.getQuantity());

        if (reservation.getRemainingAmount().compareTo(spent) < 0) {
            throw new IllegalStateException("Executed quantity exceeds reservation");
        }

        if (tradeEvent.getReceivedQty() == null) {
            throw new IllegalStateException("Missing received quantity");
        }

        BigDecimal received = normalize(tradeEvent.getReceivedQty());

        balanceFrom.setLockedQty(balanceFrom.getLockedQty().subtract(spent));
        balanceFrom.setUpdatedAt(Instant.now());

        BigDecimal remaining = reservation.getRemainingAmount().subtract(spent);

        reservation.setRemainingAmount(remaining);

        if (remaining.compareTo(BigDecimal.ZERO) == 0) {
            reservationStateMachine.changeStatus(reservation, ReservationStatus.CONFIRMED);
        }

        balanceTo.setQuantity(balanceTo.getQuantity().add(received));
        balanceTo.setUpdatedAt(Instant.now());
        reservation.setUpdatedAt(Instant.now());

        reservationRepository.saveAndFlush(reservation);
        wallet.setUpdatedAt(Instant.now());
        walletRepository.saveAndFlush(wallet);
        log.info("Confirmed reservation for wallet:{} reservation:{}, saga:{}, event:{}",
                wallet.getWalletId(),
                reservation.getId(),
                tradeEvent.getSagaId(),
                tradeEvent.getEventId());
        return true;
    }

    @Override
    @Transactional
    public boolean release(String keycloakId, TradeEvent tradeEvent) {
        validateAmount(tradeEvent.getQuantity());
        Reservation reservation = getReservation(tradeEvent);
        Wallet wallet = getWallet(keycloakId);

        if (!reservation.getKeycloakId().equals(keycloakId)) {
            throw new IllegalStateException("Reservation does not belong to user: " + keycloakId);
        }

        if (reservation.getStatus() == ReservationStatus.RELEASED) {
            log.info("Reservation already released. Reconfirming compensation: saga:{}",
                    tradeEvent.getSagaId());
            return true;
        }

        if (reservation.getStatus() != ReservationStatus.ACTIVE) {
            throw new InvalidReservationTransitionException(reservation.getStatus(), ReservationStatus.RELEASED);
        }

        Balance balance = getBalanceOrThrow(wallet, reservation.getCurrency());

        BigDecimal amount = normalize(reservation.getRemainingAmount());

        balance.setLockedQty(balance.getLockedQty().subtract(amount));
        balance.setQuantity(balance.getQuantity().add(amount));
        balance.setUpdatedAt(Instant.now());

        reservation.setRemainingAmount(BigDecimal.ZERO);
        reservationStateMachine.changeStatus(reservation, ReservationStatus.RELEASED);
        reservation.setUpdatedAt(Instant.now());
        wallet.setUpdatedAt(Instant.now());

        reservationRepository.saveAndFlush(reservation);
        walletRepository.saveAndFlush(wallet);
        log.info("Released reservation for wallet:{} reservation:{} saga:{}, event:{}",
                wallet.getWalletId(),
                reservation.getId(),
                tradeEvent.getSagaId(),
                tradeEvent.getEventId());
        return true;
    }

    private Wallet getWallet(String keycloakId) {
        Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(keycloakId)
                .orElseThrow(() -> new WalletNotFoundException(String
                        .format("Wallet for keycloakId: %s not found", keycloakId)));
        return wallet;
    }

    private Balance getBalanceOrThrow(Wallet wallet, String currency) {
        Balance balance = wallet.getBalances().get(currency);
        if (balance == null) {
            log.warn("Balance for wallet:{} currency:{} not found", wallet.getWalletId(), currency);
            throw new BalanceNotFoundException(String.format("Balance for wallet:%s currency:%s not found",
                    wallet.getWalletId(), currency));
        }
        return balance;
    }

    private static Balance getBalanceOrCreate(Wallet wallet, String currency) {
        Balance balance = wallet.getBalances()
                .computeIfAbsent(currency, c -> new Balance(c, BigDecimal.ZERO, BigDecimal.ZERO));
        log.info("Created balance for wallet:{}, currency:{}", wallet.getWalletId(), currency);
        return balance;
    }

    private Reservation getReservation(TradeEvent tradeEvent) {
        return reservationRepository
                .findBySagaId(tradeEvent.getSagaId())
                .orElseThrow(() -> new ReservationNotFoundException(
                        String.format("Reservation not found for trade event:%s saga:%s",
                                tradeEvent.getEventId(),
                                tradeEvent.getSagaId())));
    }

    private void validateAmount(BigDecimal amount) {
        if (amount == null || amount.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("Amount must be positive");
        }
    }

    private BigDecimal normalize(BigDecimal amount) {
        return amount.setScale(scale, RoundingMode.HALF_UP);
    }

    private WalletResponse getWalletResponse(Wallet wallet) {
        String mainCurrency = wallet.getMainCurrencyId();
        List<Balance> balancesList = new ArrayList<>(wallet.getBalances().values());

        List<ConversionRequest> conversionRequests = balancesList.stream()
                .filter(balance -> balance.getQuantity().compareTo(BigDecimal.ZERO) != 0)
                .map(balance -> new ConversionRequest(
                        balance.getCurrency(),
                        mainCurrency,
                        balance.getQuantity()
                ))
                .toList();

        List<ConversionResponse> conversionResponses = new ArrayList<>();

        if (!conversionRequests.isEmpty()) {
            conversionResponses = ratesService
                    .batchConvert(new BatchConversionRequest(conversionRequests));
        }

        Map<String, BalanceResponse> balances = getBalanceResponseMap(balancesList, conversionResponses);

        return new WalletResponse(
                wallet.getKeycloakId(),
                mainCurrency,
                wallet.getCreatedAt(),
                balances
        );
    }

    private static Map<String, BalanceResponse> getBalanceResponseMap(
            List<Balance> balancesList,
            List<ConversionResponse> conversionResponses) {

        Map<String, BalanceResponse> balances = new LinkedHashMap<>();
        int conversionIndex = 0;

        for (Balance balance : balancesList) {
            BigDecimal convertedAmount;

            if (balance.getQuantity().compareTo(BigDecimal.ZERO) == 0) {
                convertedAmount = BigDecimal.ZERO;
            } else {
                convertedAmount = conversionResponses.get(conversionIndex++).outputAmount();
            }

            balances.put(balance.getCurrency(),
                    new BalanceResponse(
                            balance.getCurrency(),
                            balance.getQuantity().doubleValue(),
                            convertedAmount.doubleValue()
                    ));
        }
        return balances;
    }
}
