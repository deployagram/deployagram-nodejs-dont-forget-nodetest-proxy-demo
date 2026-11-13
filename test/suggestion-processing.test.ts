import { randomUUID } from 'node:crypto';
import { SchemaRegistry } from '@kafkajs/confluent-schema-registry';
import { recordConsumedMessages } from '@deployagram/kafkajs';
import { DiagramLoggerClient } from '@deployagram/logger-client';
import { useDeployagram } from './support/deployagram.js';
import type { StartedKafkaContainer } from '@testcontainers/kafka';
import type { StartedTestContainer } from 'testcontainers';
import assert from 'node:assert/strict';
import { after, before, beforeEach, describe, it } from 'node:test';
import { startApplication, type RunningApplication } from '../src/app.js';
import {
  brokersOf,
  createTopic,
  waitUntilBrokerReady,
  networkBootstrapServersOf,
  produce,
  SUGGESTIONS_TOPIC,
  startKafka,
} from './support/kafka.js';
import { EMAIL_PATH, EMAILER_PORT, EmailerDouble } from './support/emailer-double.js';
import { waitFor } from './support/wait-for.js';
import {
  networkSchemaRegistryUrlOf,
  registerSuggestionSchema,
  schemaRegistryUrlOf,
  startSchemaRegistry,
} from './support/schema-registry.js';

/** The suggestion written to the topic. */
const SUGGESTION_MESSAGE = {
  email: 'vitest@nodejs.com',
  suggestion: {
    name: 'Refactoring',
    edition: '1st',
    format: 'paperback',
    authors: ['Fowler Martin', 'Beck Kent'],
  },
};

/** The email the application should send for that suggestion. Authors are reduced to surnames. */
const EXPECTED_EMAIL = {
  email: 'vitest@nodejs.com',
  subject: "Don't forget to check this out!",
  body: "We think you've recently considered Refactoring (Fowler, Beck). The 1st edition is available in paperback!",
};

describe('SuggestionProcessingTest', () => {
  // Starts or finds the Collector and the Proxy, posts the Proxy configuration before each test, and
  // marks each test's end on the Collector. The Proxy forwards the Emailer's calls to the double.
  const deployagram = useDeployagram({
    name: 'SuggestionProcessingTest',
    proxyConfig: {
      'proxy.namesOfSourceApps.Emailer/email': 'DontForget',
      'proxy.proxiedAppNames.Emailer/email': 'ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer',
      'proxy.proxiedApps.Emailer/email': `http://host.docker.internal:${EMAILER_PORT}${EMAIL_PATH}`,
    },
    environment: {
      loggerEnvironment: { KAFKA_BROKER_LOCATION_MODE: 'RUNTIME', SCHEMA_REGISTRY_LOCATION_MODE: 'RUNTIME' },
    },
  });

  let kafka: StartedKafkaContainer;
  let schemaRegistry: StartedTestContainer;
  let registry: SchemaRegistry;
  let schemaId: number;
  let emailer: EmailerDouble;
  let application: RunningApplication;
  let brokers: string[];
  let logger: DiagramLoggerClient;

  before(async () => {
    // Unique names per run, so a run never reaches another run's containers.
    const suffix = randomUUID().slice(0, 8);
    const kafkaAlias = `dontforget-kafka-${suffix}`;
    const registryAlias = `dontforget-schema-registry-${suffix}`;

    kafka = await startKafka(kafkaAlias);
    brokers = brokersOf(kafka);
    await waitUntilBrokerReady(brokers);
    await createTopic(brokers, SUGGESTIONS_TOPIC);

    schemaRegistry = await startSchemaRegistry(registryAlias, kafkaAlias);
    const schemaRegistryUrl = schemaRegistryUrlOf(schemaRegistry);
    registry = new SchemaRegistry({ host: schemaRegistryUrl });
    schemaId = await registerSuggestionSchema(registry);

    // The Collector reads each consumed record from the broker and decodes it with the registry.
    // It reaches them by their names on the Deployagram network.
    logger = new DiagramLoggerClient({ baseUrl: deployagram.collectorUrl });
    await logger.configureKafkaBroker(networkBootstrapServersOf(kafkaAlias));
    await logger.configureSchemaRegistry(networkSchemaRegistryUrlOf(registryAlias));

    emailer = new EmailerDouble();
    await emailer.start();

    application = await startApplication({
      kafkaBrokers: brokers,
      schemaRegistryUrl,
      // The application calls the Emailer through the Proxy, which forwards to the double.
      emailerBaseUrl: deployagram.proxyUrl,
      wrapEachMessage: (handler) => recordConsumedMessages({ logger, consumingApp: 'DontForget' }, handler),
    });
  }, { timeout: 180_000 });

  beforeEach(() => {
    emailer.clear();
  });

  after(async () => {
    await application?.stop();
    await emailer?.stop();
    await schemaRegistry?.stop();
    await kafka?.stop();
  });

  it('messageIsProcessed', async () => {
    await whenMessageArrivesOnKafka();

    await thenEmailerIsCalled();
  });

  async function whenMessageArrivesOnKafka(): Promise<void> {
    const value = await registry.encode(schemaId, SUGGESTION_MESSAGE);
    await produce(brokers, SUGGESTIONS_TOPIC, value);
  }

  async function thenEmailerIsCalled(): Promise<void> {
    await waitFor(
      () => {
        assert.equal(emailer.requests().length, 1);
        const [call] = emailer.requests();
        assert.equal(call!.method, 'POST');
        assert.equal(call!.path, EMAIL_PATH);
        assert.equal(call!.contentType, 'application/json');
        assert.equal(call!.accept, 'application/json');
        assert.deepEqual(call!.body, EXPECTED_EMAIL);
      },
      { timeout: 5_000, interval: 100 },
    );
  }
});
