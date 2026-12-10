package com.krasimirkolchev.walletservice.messaging;

import com.krasimirkolchev.apicommon.event.UserEvent;
import com.krasimirkolchev.walletservice.service.InboxService;
import com.krasimirkolchev.walletservice.service.WalletService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Slf4j
@Service
public class UserEventProcessor {
    private final WalletService walletService;
    private final InboxService inboxService;

    @Autowired
    public UserEventProcessor(WalletService walletService, InboxService inboxService) {
        this.walletService = walletService;
        this.inboxService = inboxService;
    }

    @Transactional
    public boolean process(UserEvent event) {
        if (!inboxService.register(event.eventId())) {
            return false;
        }

        switch (event.userEventType()) {
            case CREATED -> walletService.createWallet(event);
            case ROLE_CHANGED -> log.info("Role changed for user with keycloakId:{} - no wallet action taken",
                    event.keycloakId());
            case DELETED -> walletService.disableWallet(event.keycloakId());
        }
        return true;
    }
}
