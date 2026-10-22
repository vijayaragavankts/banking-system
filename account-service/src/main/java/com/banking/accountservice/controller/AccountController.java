package com.banking.accountservice.controller;

import com.banking.accountservice.service.AccountService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/accounts")
@Slf4j
@RequiredArgsConstructor
public class AccountController {

    private final AccountService accountService;

    /*
        createAccount()
        getAccount()
        getBalance()
        blockAccount()

        detectBalance() - SAGA STEP 1
        creditBalance() - SAGA STEP 4
            1. CreditReceiver()
            2. CreditSender() - Refund

     */

}
