# Deployagram Node.js Don't Forget demo (node:test)

The application reads suggestions from a Kafka topic, `ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic`,
and sends an email for each one by calling the Emailer over HTTP (`POST /Emailer/email`). Each message is Avro, with its
schema held in Confluent Schema Registry.

The service test calls the Emailer through a plain HTTP test double on port 9050.

## Tests

```bash
npm install
npm test
```

Docker must be running. The service test starts Kafka and the Schema Registry, sends a suggestion to the topic, and
checks that the application calls the Emailer with the right email.
