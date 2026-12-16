package org.example.kafka.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.example.kafka.exception.VeiculoInvalidoException;
import org.example.kafka.model.Veiculo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

@Service
public class KafkaConsumerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerService.class);

    private final JsonMapper jsonMapper;
    private final VeiculoValidator veiculoValidator;

    public KafkaConsumerService(JsonMapper jsonMapper, VeiculoValidator veiculoValidator) {
        this.jsonMapper = jsonMapper;
        this.veiculoValidator = veiculoValidator;
    }

    /**
     * Retry nao bloqueante: se o processamento falhar, o Spring Kafka republica a mensagem
     * no topico de retry ({@code mensagens-retry}) e, esgotadas as tentativas, no DLT
     * ({@code mensagens-dlt} = topico + sufixo "-dlt"; deve bater com {@code app.kafka.dlt-topic}).
     * <p>
     * {@link VeiculoInvalidoException} (ex.: marca Fiat) nao se resolve com retry: vai direto para o DLT.
     */
    @RetryableTopic(
            attempts = "${app.kafka.retry.max-attempts}",
            backOff = @BackOff(delayString = "${app.kafka.retry.interval-ms}"),
            exclude = VeiculoInvalidoException.class,
            traversingCauses = "true",
            dltTopicSuffix = "-dlt",
            // se o proprio @DltHandler falhar, apenas loga (o padrao republicaria no DLT em loop)
            dltStrategy = DltStrategy.FAIL_ON_ERROR)
    @KafkaListener(topics = "${app.kafka.topic}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(ConsumerRecord<String, String> record) {
        log.info("Mensagem recebida: '{}' (key={}, topico={}, offset={})",
                record.value(), record.key(), record.topic(), record.offset());
        process(record.value());
    }

    public void process(String message) {
        Veiculo veiculo = jsonMapper.readValue(message, Veiculo.class);

        // Lanca VeiculoInvalidoException -> mensagem vai direto para o DLT
        veiculoValidator.validar(veiculo);

        log.info("Veiculo {} processado com sucesso", veiculo.placa());
    }

    /**
     * Consome as mensagens que chegaram ao DLT. O envio para o DLT e feito pelo
     * {@link RetryableTopic}; aqui apenas registramos o motivo da falha.
     */
    @DltHandler
    public void dlt(ConsumerRecord<String, String> record,
                    @Header(name = KafkaHeaders.EXCEPTION_MESSAGE, required = false) String erro) {
        log.error("Mensagem '{}' (key={}) enviada para o DLT {}: {}",
                record.value(), record.key(), record.topic(), erro);
    }
}
