package com.krasimirkolchev.walletservice.unitTests;

import com.krasimirkolchev.apicommon.dto.BatchConversionRequest;
import com.krasimirkolchev.apicommon.dto.ConversionRequest;
import com.krasimirkolchev.apicommon.dto.ConversionResponse;
import com.krasimirkolchev.apicommon.event.TradeEvent;
import com.krasimirkolchev.apicommon.event.UserEvent;
import com.krasimirkolchev.walletservice.dto.*;
import com.krasimirkolchev.walletservice.enums.ReservationStatus;
import com.krasimirkolchev.walletservice.enums.TransactionType;
import com.krasimirkolchev.walletservice.exception.BalanceNotFoundException;
import com.krasimirkolchev.walletservice.exception.WalletNotFoundException;
import com.krasimirkolchev.walletservice.persistence.*;
import com.krasimirkolchev.walletservice.service.RatesServiceImpl;
import com.krasimirkolchev.walletservice.service.ReservationStateMachine;
import com.krasimirkolchev.walletservice.service.WalletServiceImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;

import static com.krasimirkolchev.walletservice.common.WalletTestsCommon.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class WalletServiceImplTest {
    private static final int CONVERSION_SCALE = 8;
    @Mock
    private WalletRepository walletRepository;
    @Mock
    private RatesServiceImpl ratesService;
    @Mock
    private ReservationRepository reservationRepository;
    @Mock
    private InboxEventRepository inboxRepository;
    @Mock
    private ReservationStateMachine reservationStateMachine;
    private WalletServiceImpl walletService;

    @BeforeEach
    void setUp() {
        walletService = new WalletServiceImpl(
                CONVERSION_SCALE,
                walletRepository,
                ratesService,
                reservationRepository,
                reservationStateMachine
        );
    }

    @Test
    void createWallet_shouldCreateWalletWithUsdBalance() {
        UserEvent event = createUserCreatedEvent();

        when(walletRepository.existsByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(false);

        Wallet savedWallet = createWallet();
        savedWallet.setWalletId("wallet-1");

        when(walletRepository.saveAndFlush(any(Wallet.class))).thenReturn(savedWallet);

        walletService.createWallet(event);

        ArgumentCaptor<Wallet> captor = ArgumentCaptor.forClass(Wallet.class);

        verify(walletRepository).existsByKeycloakIdAndDisabledFalse(KEYCLOAK_ID);
        verify(walletRepository).saveAndFlush(captor.capture());

        Wallet wallet = captor.getValue();

        assertThat(wallet.getKeycloakId()).isEqualTo(KEYCLOAK_ID);
        assertThat(wallet.getMainCurrencyId()).isEqualTo(CURRENCY_USD);
        assertThat(wallet.getBalances()).containsKey(CURRENCY_USD);

        Balance usd = wallet.getBalances().get(CURRENCY_USD);

        assertThat(usd.getCurrency()).isEqualTo(CURRENCY_USD);
        assertThat(usd.getQuantity()).isEqualByComparingTo("0");
        assertThat(usd.getLockedQty()).isEqualByComparingTo("0");
    }

    @Test
    void createWallet_shouldIgnoreDuplicateEvent() {
        UserEvent event = createUserCreatedEvent();
        Wallet savedWallet = createWallet();
        savedWallet.setWalletId("wallet-1");

        when(walletRepository.existsByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(true);

        walletService.createWallet(event);

        verify(walletRepository).existsByKeycloakIdAndDisabledFalse(any());
        verify(walletRepository, never()).saveAndFlush(any());
    }

    @Test
    void createWallet_shouldNotCreateSecondWalletForExistingUser() {
        UserEvent event = createUserCreatedEvent();

        when(walletRepository.existsByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(true);

        walletService.createWallet(event);

        verify(walletRepository).existsByKeycloakIdAndDisabledFalse(KEYCLOAK_ID);
        verify(walletRepository, never()).saveAndFlush(any());
    }

    @Test
    void addCurrency_shouldAddNewCurrency() {
        Wallet wallet = createWallet();

        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));
        when(walletRepository.saveAndFlush(wallet)).thenReturn(wallet);

        mockBatchConversion(
                conversion(CURRENCY_USD, CURRENCY_USD, "100.00", "1.00"),
                conversion(CURRENCY_EUR, CURRENCY_USD, "0.00", "1.10")
        );

        WalletResponse response = walletService.addCurrency(
                KEYCLOAK_ID,
                new AddNewBalanceRequest(CURRENCY_EUR)
        );

        Balance eur = wallet.getBalances().get(CURRENCY_EUR);

        assertThat(eur).isNotNull();
        assertThat(eur.getCurrency()).isEqualTo(CURRENCY_EUR);
        assertThat(eur.getQuantity()).isEqualByComparingTo("0");
        assertThat(eur.getLockedQty()).isEqualByComparingTo("0");

        assertThat(response.balances()).containsKey(CURRENCY_EUR);

        verify(walletRepository).saveAndFlush(wallet);
    }

    @Test
    void addCurrency_shouldRejectExistingCurrency() {
        Wallet wallet = createWallet();

        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));

        assertThatThrownBy(() -> walletService.addCurrency(
                KEYCLOAK_ID,
                new AddNewBalanceRequest(CURRENCY_USD)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Currency already exists");

        verify(walletRepository, never()).saveAndFlush(any());
    }

    @Test
    void addCurrency_shouldThrowWhenWalletDoesNotExist() {
        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> walletService.addCurrency(
                KEYCLOAK_ID,
                new AddNewBalanceRequest(CURRENCY_EUR)))
                .isInstanceOf(WalletNotFoundException.class);

        verify(walletRepository, never()).saveAndFlush(any());
    }

    @Test
    void getUserWallet_shouldReturnWalletResponse() {
        Wallet wallet = createWallet();

        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));

        mockBatchConversion(conversion(CURRENCY_USD, CURRENCY_USD, "100.00", "1.00"));

        WalletResponse response = walletService.getUserWallet(KEYCLOAK_ID);

        assertThat(response.userId()).isEqualTo(KEYCLOAK_ID);
        assertThat(response.currencyId()).isEqualTo(CURRENCY_USD);

        BalanceResponse balance = response.balances().get(CURRENCY_USD);

        assertThat(balance.currency()).isEqualTo(CURRENCY_USD);
        assertThat(balance.amount()).isEqualByComparingTo(100.00);
        assertThat(balance.balance()).isEqualByComparingTo(100.00);
    }

    @Test
    void getUserWallet_shouldConvertAllBalancesToMainCurrency() {
        Wallet wallet = new Wallet(KEYCLOAK_ID, CURRENCY_USD, new LinkedHashMap<>());

        wallet.getBalances().put(
                CURRENCY_USD,
                new Balance(CURRENCY_USD, new BigDecimal("100.00"), BigDecimal.ZERO)
        );

        wallet.getBalances().put(
                CURRENCY_EUR,
                new Balance(CURRENCY_EUR, new BigDecimal("50.00"), BigDecimal.ZERO)
        );

        wallet.getBalances().put(
                "BTC",
                new Balance("BTC", new BigDecimal("0.01"), BigDecimal.ZERO)
        );

        wallet.getBalances().put(
                "GBP",
                new Balance("GBP", new BigDecimal("30.00"), BigDecimal.ZERO)
        );

        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));

        mockBatchConversion(
                conversion(CURRENCY_USD, CURRENCY_USD, "100.00", "1.00"),
                conversion(CURRENCY_EUR, CURRENCY_USD, "50.00", "1.10"),
                conversion("BTC", CURRENCY_USD, "0.01", "60000.00"),
                conversion("GBP", CURRENCY_USD, "30.00", "1.27")
        );

        WalletResponse response = walletService.getUserWallet(KEYCLOAK_ID);

        assertThat(response.currencyId()).isEqualTo(CURRENCY_USD);
        assertThat(response.balances().get(CURRENCY_USD).amount()).isEqualByComparingTo(100.00);
        assertThat(response.balances().get(CURRENCY_USD).balance()).isEqualByComparingTo(100.00);
        assertThat(response.balances().get("EUR").amount()).isEqualByComparingTo(50.00);
        assertThat(response.balances().get("EUR").balance()).isEqualByComparingTo(55.00);
        assertThat(response.balances().get("BTC").amount()).isEqualByComparingTo(0.01);
        assertThat(response.balances().get("BTC").balance()).isEqualByComparingTo(600.00);
        assertThat(response.balances().get("GBP").amount()).isEqualByComparingTo(30.00);
        assertThat(response.balances().get("GBP").balance()).isEqualByComparingTo(38.10);
    }

    @Test
    void getUserWallet_shouldThrowWhenWalletDoesNotExist() {
        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> walletService.getUserWallet(KEYCLOAK_ID))
                .isInstanceOf(WalletNotFoundException.class);

        verifyNoInteractions(ratesService);
    }

    @Test
    void walletOperation_shouldCreditExistingBalance() {
        Wallet wallet = createWallet();

        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));
        when(walletRepository.saveAndFlush(wallet)).thenReturn(wallet);

        mockBatchConversion(conversion(CURRENCY_USD, CURRENCY_USD, "150.00", "1.00"));

        BalanceChange change = new BalanceChange(CURRENCY_USD, new BigDecimal("50.00"), TransactionType.CREDIT);

        WalletResponse response = walletService.walletOperation(
                KEYCLOAK_ID,
                new BalanceChangeRequest(List.of(change))
        );

        assertThat(wallet.getBalances().get(CURRENCY_USD).getQuantity()).isEqualByComparingTo("150.00");
        assertThat(response.balances().get(CURRENCY_USD).amount()).isEqualByComparingTo(150.00);
        assertThat(response.balances().get(CURRENCY_USD).balance()).isEqualByComparingTo(150.00);

        verify(walletRepository).saveAndFlush(wallet);
    }

    @Test
    void walletOperation_shouldCreateBalanceForNewCreditCurrency() {
        Wallet wallet = createWallet();

        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));
        when(walletRepository.saveAndFlush(wallet)).thenReturn(wallet);

        mockBatchConversion(
                conversion(CURRENCY_USD, CURRENCY_USD, "100.00", "1.00"),
                conversion(CURRENCY_EUR, CURRENCY_USD, "50.00", "1.10")
        );

        BalanceChange change = new BalanceChange(CURRENCY_EUR, new BigDecimal("50.00"), TransactionType.CREDIT);

        WalletResponse response = walletService.walletOperation(
                KEYCLOAK_ID,
                new BalanceChangeRequest(List.of(change))
        );

        Balance eur = wallet.getBalances().get(CURRENCY_EUR);

        assertThat(eur).isNotNull();
        assertThat(eur.getQuantity()).isEqualByComparingTo("50.00");
        assertThat(response.balances().get(CURRENCY_EUR).balance()).isEqualByComparingTo(55.00);
    }

    @Test
    void walletOperation_shouldDebitBalance() {
        Wallet wallet = createWallet();

        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));
        when(walletRepository.saveAndFlush(wallet)).thenReturn(wallet);

        mockBatchConversion(conversion(CURRENCY_USD, CURRENCY_USD, "70.00", "1.00"));

        BalanceChange change = new BalanceChange(CURRENCY_USD, new BigDecimal("30.00"), TransactionType.DEBIT);

        walletService.walletOperation(
                KEYCLOAK_ID,
                new BalanceChangeRequest(List.of(change))
        );

        assertThat(wallet.getBalances().get(CURRENCY_USD).getQuantity()).isEqualByComparingTo("70.00");
    }

    @Test
    void walletOperation_shouldRejectInsufficientBalance() {
        Wallet wallet = createWallet();

        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));

        BalanceChange change = new BalanceChange(CURRENCY_USD, new BigDecimal("150.00"), TransactionType.DEBIT);

        assertThatThrownBy(() -> walletService.walletOperation(
                KEYCLOAK_ID,
                new BalanceChangeRequest(List.of(change))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Insufficient balance");

        assertThat(wallet.getBalances().get(CURRENCY_USD).getQuantity()).isEqualByComparingTo("100.00");

        verify(walletRepository, never()).saveAndFlush(any());
    }

    @Test
    void walletOperation_shouldRejectZeroAmount() {
        Wallet wallet = createWallet();

        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));

        BalanceChange change = new BalanceChange(CURRENCY_USD, BigDecimal.ZERO, TransactionType.CREDIT);

        assertThatThrownBy(() -> walletService.walletOperation(
                KEYCLOAK_ID,
                new BalanceChangeRequest(List.of(change))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Amount must be positive");

        verify(walletRepository, never()).saveAndFlush(any());
    }

    @Test
    void walletOperation_shouldRejectNegativeAmount() {
        Wallet wallet = createWallet();

        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));

        BalanceChange change = new BalanceChange(CURRENCY_USD, new BigDecimal("-10.00"), TransactionType.CREDIT);

        assertThatThrownBy(() -> walletService.walletOperation(
                KEYCLOAK_ID,
                new BalanceChangeRequest(List.of(change))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Amount must be positive");

        verify(walletRepository, never()).saveAndFlush(any());
    }

    @Test
    void walletOperation_shouldRejectDebitForUnknownCurrency() {
        Wallet wallet = createWallet();

        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));

        BalanceChange change = new BalanceChange(CURRENCY_EUR, new BigDecimal("10.00"), TransactionType.DEBIT);

        assertThatThrownBy(() -> walletService.walletOperation(
                KEYCLOAK_ID,
                new BalanceChangeRequest(List.of(change))))
                .isInstanceOf(BalanceNotFoundException.class);

        verify(walletRepository, never()).saveAndFlush(any());
    }

    @Test
    void transfer_shouldConvertAndMoveFunds() {
        Wallet wallet = createWallet();

        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));
        when(ratesService.convert(any(ConversionRequest.class), anyString()))
                .thenReturn(conversion(CURRENCY_USD, CURRENCY_EUR, "50.00", "0.86"));

        when(walletRepository.saveAndFlush(wallet)).thenReturn(wallet);

        mockBatchConversion(
                conversion(CURRENCY_USD, CURRENCY_USD, "50.00", "1.00"),
                conversion(CURRENCY_EUR, CURRENCY_USD, "43.00", "1.10")
        );

        WalletResponse response = walletService.transfer(
                KEYCLOAK_ID,
                new TransferRequest(CURRENCY_USD, CURRENCY_EUR, new BigDecimal("50.00")));

        assertThat(wallet.getBalances().get(CURRENCY_USD).getQuantity()).isEqualByComparingTo("50.00");
        assertThat(wallet.getBalances().get(CURRENCY_EUR).getQuantity()).isEqualByComparingTo("43.00");
        assertThat(response.balances().get(CURRENCY_USD).amount()).isEqualByComparingTo(50.00);
        assertThat(response.balances().get(CURRENCY_EUR).amount()).isEqualByComparingTo(43.00);
        assertThat(response.balances().get(CURRENCY_EUR).balance()).isEqualByComparingTo(47.30);

        verify(ratesService)
                .convert(new ConversionRequest(CURRENCY_USD, CURRENCY_EUR, new BigDecimal("50.00")), "cmc");
        verify(walletRepository).saveAndFlush(wallet);
    }

    @Test
    void transfer_shouldRejectInsufficientFunds() {
        Wallet wallet = createWallet();

        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));

        assertThatThrownBy(() -> walletService.transfer(
                KEYCLOAK_ID,
                new TransferRequest(CURRENCY_USD, CURRENCY_EUR, new BigDecimal("150.00"))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Insufficient funds");

        verifyNoInteractions(ratesService);
        verify(walletRepository, never()).saveAndFlush(any());
    }

    @Test
    void transfer_shouldRejectInvalidAmount() {
        assertThatThrownBy(() -> walletService.transfer(
                KEYCLOAK_ID,
                new TransferRequest(CURRENCY_USD, CURRENCY_EUR, BigDecimal.ZERO)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Amount must be positive");

        verifyNoInteractions(ratesService);
        verify(walletRepository, never()).saveAndFlush(any());
    }

    @Test
    void transfer_shouldRejectUnknownSourceCurrency() {
        Wallet wallet = createWallet();

        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));

        assertThatThrownBy(() -> walletService.transfer(
                KEYCLOAK_ID,
                new TransferRequest(CURRENCY_EUR, "GBP", new BigDecimal("10.00"))))
                .isInstanceOf(BalanceNotFoundException.class);

        verifyNoInteractions(ratesService);
        verify(walletRepository, never()).saveAndFlush(any());
    }

    @Test
    void reserve_shouldCreateReservationAndLockFunds() {
        TradeEvent event = createTradeEvent("40.00", null);
        Wallet wallet = createWallet();

        when(reservationRepository.findBySagaId(SAGA_ID)).thenReturn(Optional.empty());
        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));

        walletService.reserve(KEYCLOAK_ID, event);

        assertThat(wallet.getBalances().get(CURRENCY_USD).getQuantity()).isEqualByComparingTo("60.00");
        assertThat(wallet.getBalances().get(CURRENCY_USD).getLockedQty()).isEqualByComparingTo("40.00");

        ArgumentCaptor<Reservation> captor = ArgumentCaptor.forClass(Reservation.class);

        verify(reservationRepository).saveAndFlush(captor.capture());
        verify(walletRepository).saveAndFlush(wallet);

        Reservation reservation = captor.getValue();

        assertThat(reservation.getSagaId()).isEqualTo(SAGA_ID);
        assertThat(reservation.getKeycloakId()).isEqualTo(KEYCLOAK_ID);
        assertThat(reservation.getCurrency()).isEqualTo(CURRENCY_USD);
        assertThat(reservation.getQuantity()).isEqualByComparingTo("40.00");
        assertThat(reservation.getRemainingAmount()).isEqualByComparingTo("40.00");
        assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.ACTIVE);
    }

    @Test
    void reserve_shouldReturnReservationResultSuccessWhenExistingReservationIsActive() {
        TradeEvent event = createTradeEvent("40.00", null);

        Reservation reservation = createReservation("40.00", ReservationStatus.ACTIVE);

        when(reservationRepository.findBySagaId(SAGA_ID)).thenReturn(Optional.of(reservation));
        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(createWallet()));

        ReservationResult result = walletService.reserve(KEYCLOAK_ID, event);

        assertThat(result.success()).isTrue();

        verify(walletRepository).findByKeycloakIdAndDisabledFalse(anyString());
    }

    @Test
    void reserve_shouldReturnFalseWhenExistingReservationIsNotActive() {
        TradeEvent event = createTradeEvent("40.00", null);

        Reservation reservation = createReservation("0.00", ReservationStatus.CONFIRMED);

        when(reservationRepository.findBySagaId(SAGA_ID)).thenReturn(Optional.of(reservation));
        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(createWallet()));

        ReservationResult result = walletService.reserve(KEYCLOAK_ID, event);

        assertThat(result.success()).isFalse();

        verify(walletRepository).findByKeycloakIdAndDisabledFalse(anyString());
    }

    @Test
    void reserve_shouldRejectInsufficientFunds() {
        TradeEvent event = createTradeEvent("150.00", null);

        Wallet wallet = createWallet();
        wallet.getBalances().get(CURRENCY_USD).setQuantity(BigDecimal.ZERO);

        when(reservationRepository.findBySagaId(SAGA_ID)).thenReturn(Optional.empty());
        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));

        assertThat(walletService.reserve(KEYCLOAK_ID, event).success()).isFalse();

        verify(reservationRepository, never()).saveAndFlush(any());
        verify(walletRepository, never()).saveAndFlush(any());
    }

    @Test
    void confirm_shouldConfirmReservationAndCreditTargetBalance() {
        TradeEvent event = createTradeEvent("40.00", "36.00");

        Reservation reservation = createReservation("40.00", ReservationStatus.ACTIVE);

        Wallet wallet = createWallet();

        // State after reservation:
        // available USD = 60
        // locked USD    = 40
        wallet.getBalances()
                .get(CURRENCY_USD)
                .setQuantity(new BigDecimal("60.00"));

        wallet.getBalances()
                .get(CURRENCY_USD)
                .setLockedQty(new BigDecimal("40.00"));

        when(reservationRepository.findBySagaId(SAGA_ID)).thenReturn(Optional.of(reservation));
        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));
        when(walletRepository.saveAndFlush(wallet)).thenReturn(wallet);

        walletService.confirm(KEYCLOAK_ID, event);

        assertThat(wallet.getBalances().get(CURRENCY_USD).getQuantity()).isEqualByComparingTo("60.00");
        assertThat(wallet.getBalances().get(CURRENCY_USD).getLockedQty()).isEqualByComparingTo("0.00");
        assertThat(wallet.getBalances().get(CURRENCY_EUR).getQuantity()).isEqualByComparingTo("36.00");
        assertThat(reservation.getRemainingAmount()).isEqualByComparingTo("0.00");
        assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.ACTIVE);

        verify(reservationStateMachine).changeStatus(reservation, ReservationStatus.CONFIRMED);
        verify(reservationRepository).saveAndFlush(reservation);
        verify(walletRepository).saveAndFlush(wallet);
    }

    @Test
    void confirm_shouldRejectExecutedQuantityGreaterThanReservation() {
        TradeEvent event = createTradeEvent("50.00", "45.00");

        Reservation reservation = createReservation("40.00", ReservationStatus.ACTIVE);

        Wallet wallet = createWallet();

        when(reservationRepository.findBySagaId(SAGA_ID)).thenReturn(Optional.of(reservation));
        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));

        assertThatThrownBy(() -> walletService.confirm(KEYCLOAK_ID, event))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Executed quantity exceeds reservation");

        verify(reservationRepository, never()).saveAndFlush(any());
        verify(walletRepository, never()).saveAndFlush(any());
        verifyNoInteractions(reservationStateMachine);
    }

    @Test
    void confirm_shouldRejectMissingReceivedQuantity() {
        TradeEvent event = createTradeEvent("40.00", null);

        Reservation reservation = createReservation("40.00", ReservationStatus.ACTIVE);

        Wallet wallet = createWallet();

        when(reservationRepository.findBySagaId(SAGA_ID)).thenReturn(Optional.of(reservation));
        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));

        assertThatThrownBy(() -> walletService.confirm(KEYCLOAK_ID, event))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Missing received quantity");

        verify(reservationRepository, never()).saveAndFlush(any());
        verify(walletRepository, never()).saveAndFlush(any());
    }

    @Test
    void release_shouldReleaseReservationAndUnlockFunds() {
        TradeEvent event = createTradeEvent("40.00", null);

        Reservation reservation = createReservation("40.00", ReservationStatus.ACTIVE);

        Wallet wallet = createWallet();

        // State after reservation:
        wallet.getBalances().get(CURRENCY_USD).setQuantity(new BigDecimal("60.00"));
        wallet.getBalances().get(CURRENCY_USD).setLockedQty(new BigDecimal("40.00"));

        when(reservationRepository.findBySagaId(SAGA_ID)).thenReturn(Optional.of(reservation));
        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(wallet));
        when(walletRepository.saveAndFlush(wallet)).thenReturn(wallet);

        walletService.release(KEYCLOAK_ID, event);

        assertThat(wallet.getBalances().get(CURRENCY_USD).getQuantity()).isEqualByComparingTo("100.00");
        assertThat(wallet.getBalances().get(CURRENCY_USD).getLockedQty()).isEqualByComparingTo("0.00");
        assertThat(reservation.getRemainingAmount()).isEqualByComparingTo("0.00");

        verify(reservationStateMachine).changeStatus(reservation, ReservationStatus.RELEASED);
        verify(reservationRepository).saveAndFlush(reservation);
        verify(walletRepository).saveAndFlush(wallet);
    }

    @Test
    void release_shouldDoNothingWhenAlreadyReleased() {
        TradeEvent event = createTradeEvent("40.00", null);

        Reservation reservation = createReservation("0.00", ReservationStatus.RELEASED);

        when(reservationRepository.findBySagaId(SAGA_ID)).thenReturn(Optional.of(reservation));
        when(walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)).thenReturn(Optional.of(createWallet()));

        walletService.release(KEYCLOAK_ID, event);

        verify(reservationRepository).findBySagaId(SAGA_ID);

        verify(walletRepository).findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID);
        verifyNoInteractions(reservationStateMachine);
    }

    private void mockBatchConversion(ConversionResponse... responses) {
        when(ratesService.batchConvert(any(BatchConversionRequest.class)
//                , anyString()
        )).thenReturn(List.of(responses));
    }
}
