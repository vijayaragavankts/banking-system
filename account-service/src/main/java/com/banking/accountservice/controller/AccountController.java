package com.banking.accountservice.controller;

import com.banking.accountservice.dto.AccountResponse;
import com.banking.accountservice.dto.CreateAccountRequest;
import com.banking.accountservice.service.AccountService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;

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

    @PostMapping
    public ResponseEntity<AccountResponse> createAccount(
            @Valid @RequestBody CreateAccountRequest createAccountRequest
            ){

        return ResponseEntity.status(HttpStatus.CREATED).body(accountService.createAccount(createAccountRequest));
    }

    @GetMapping("/{accountNumber}")
    public ResponseEntity<AccountResponse> getAccount(@PathVariable String accountNumber){
        return ResponseEntity.ok(accountService.getAccount(accountNumber));
    }

    @GetMapping("/{accountNumber}/balance")
    public ResponseEntity<BigDecimal> getBalance(@PathVariable String accountNumber){
        return ResponseEntity.ok(accountService.getBalance(accountNumber));
    }

    @PutMapping("/{accountNumber}/block")
    public ResponseEntity<String> blockAccount(@PathVariable String accountNumber){
        accountService.blockAccount(accountNumber);
        return ResponseEntity.ok("Account blocked Successfully");
    }

    /*

        SAGA STEP 1 - DETECT BALANCE
        called by transaction service when transfer is initiated

     */

    @PutMapping("/{accountNumber}/detuct")
    public ResponseEntity<String> detectBalance(@PathVariable String accountNumber, @RequestParam BigDecimal amount){
        accountService.detectBalance(accountNumber,amount);
        return ResponseEntity.ok("Balance deducted Successfully");
    }

    /*

        SAGA STEP 4 - Compensating transaction endpoint
        called by transaction service
        1. Fraud detected - refund sender (undo STEP 1)
        2. Transaction completed - credit receiver

     */

    @PutMapping("/{accountNumber}/credit")
    public ResponseEntity<String> creditBalance(@PathVariable String accountNumber, @RequestParam BigDecimal amount){
        accountService.creditBalance(accountNumber, amount);
        return ResponseEntity.ok("BALANCE CREDITED SUCCESSFULLY");
    }

}
