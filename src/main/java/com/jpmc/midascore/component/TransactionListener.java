package com.jpmc.midascore.component;

import com.jpmc.midascore.entity.TransactionRecord;
import com.jpmc.midascore.entity.UserRecord;
import com.jpmc.midascore.foundation.Incentive;
import com.jpmc.midascore.foundation.Transaction;
import com.jpmc.midascore.repository.UserRepository;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

@Component
public class TransactionListener {

    private final UserRepository userRepository;
    private final DatabaseConduit databaseConduit;
    private final RestTemplate restTemplate;

    static final org.slf4j.Logger logger = org.slf4j.LoggerFactory.getLogger(TransactionListener.class);

    public TransactionListener(UserRepository userRepository, DatabaseConduit databaseConduit) {
        this.userRepository = userRepository;
        this.databaseConduit = databaseConduit;
        this.restTemplate = new RestTemplate();
    }

    @KafkaListener(topics = "${general.kafka-topic}", groupId = "midas-group")
    public void listen(Transaction transaction) {
        logger.info("RECEIVED_TRANSACTION: " + transaction.getAmount());
        UserRecord sender = userRepository.findById(transaction.getSenderId());
        UserRecord recipient = userRepository.findById(transaction.getRecipientId());

        if (sender != null && recipient != null) {
            if (sender.getBalance() >= transaction.getAmount()) {
                // Call incentive API
                Incentive incentive = restTemplate.postForObject("http://localhost:8080/incentive", transaction, Incentive.class);
                float incentiveAmount = (incentive != null) ? incentive.getAmount() : 0.0f;

                // Adjust balances
                sender.setBalance(sender.getBalance() - transaction.getAmount());
                recipient.setBalance(recipient.getBalance() + transaction.getAmount() + incentiveAmount);

                // Save updated users
                databaseConduit.save(sender);
                databaseConduit.save(recipient);

                // Create and save TransactionRecord
                TransactionRecord record = new TransactionRecord(sender, recipient, transaction.getAmount(), incentiveAmount);
                databaseConduit.save(record);
            }
        }
    }
}
