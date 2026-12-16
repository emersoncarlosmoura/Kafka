package org.example.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.example.kafka.controller.VeiculosController;
import org.example.kafka.exception.VeiculoInvalidoException;
import org.example.kafka.model.Veiculo;
import org.example.kafka.service.KafkaConsumerService;
import org.example.kafka.service.KafkaProducerService;
import org.example.kafka.service.VeiculoCsvService;
import org.example.kafka.service.VeiculoValidator;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.SendResult;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "app.kafka.retry.interval-ms=100"
})
@EmbeddedKafka(partitions = 1, topics = {"${app.kafka.topic}", "${app.kafka.dlt-topic}"})
class KafkaApplicationTests {

    @Autowired
    private KafkaProducerService producer;

    @Autowired
    private VeiculosController veiculosController;

    @Autowired
    private ConsumerFactory<String, String> consumerFactory;

    @Autowired
    private VeiculoCsvService veiculoCsvService;

    @Autowired
    private VeiculoValidator veiculoValidator;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private JsonMapper jsonMapper;

    @Value("${app.kafka.topic}")
    private String topic;

    @Value("${app.kafka.dlt-topic}")
    private String dltTopic;

    @MockitoSpyBean
    private KafkaConsumerService consumer;

    @Test
    void contextLoads() {
    }

    @Test
    void processaCsvEnviaAprovadosParaTopicoEReprovadosFiatParaDlt() throws Exception {
        List<Veiculo> veiculos = veiculoCsvService.lerVeiculos();
        assertThat(veiculos).hasSize(20);

        List<Veiculo> aprovados = new ArrayList<>();
        List<Veiculo> reprovados = new ArrayList<>();
        List<SendResult<String, String>> enviadosTopico = new ArrayList<>();
        List<SendResult<String, String>> enviadosDlt = new ArrayList<>();

        // cada linha do CSV vira uma mensagem: aprovada -> topico 'mensagens', reprovada -> DLT
        for (Veiculo veiculo : veiculos) {
            String json = jsonMapper.writeValueAsString(veiculo);
            try {
                veiculoValidator.validar(veiculo);
                aprovados.add(veiculo);
                enviadosTopico.add(producer.send(veiculo.placa(), json).get(10, TimeUnit.SECONDS));
            } catch (VeiculoInvalidoException e) {
                reprovados.add(veiculo);
                ProducerRecord<String, String> registroDlt = new ProducerRecord<>(dltTopic, veiculo.placa(), json);
                registroDlt.headers().add(KafkaHeaders.EXCEPTION_MESSAGE,
                        e.getMessage().getBytes(StandardCharsets.UTF_8));
                enviadosDlt.add(kafkaTemplate.send(registroDlt).get(10, TimeUnit.SECONDS));
            }
        }

        // somente os 3 Fiat foram reprovados; as outras 17 linhas foram aprovadas
        assertThat(reprovados).extracting(Veiculo::placa)
                .containsExactly("QRS5T67", "BCD3E45", "RST4U56");
        assertThat(reprovados).allSatisfy(veiculo -> assertThat(veiculo.marca()).isEqualTo("Fiat"));
        assertThat(aprovados).hasSize(17)
                .noneSatisfy(veiculo -> assertThat(veiculo.marca()).isEqualTo("Fiat"));

        // topico 'mensagens' recebeu exatamente os aprovados
        List<ConsumerRecord<String, String>> registrosTopico = lerRegistrosEnviados(topic, enviadosTopico);
        assertThat(registrosTopico).extracting(ConsumerRecord::key)
                .containsExactlyElementsOf(aprovados.stream().map(Veiculo::placa).toList());
        assertThat(registrosTopico).noneSatisfy(record ->
                assertThat(record.value()).contains("\"marca\":\"Fiat\""));

        // DLT recebeu exatamente os reprovados (Fiat), com o motivo no header
        List<ConsumerRecord<String, String>> registrosDlt = lerRegistrosEnviados(dltTopic, enviadosDlt);
        assertThat(registrosDlt).extracting(ConsumerRecord::key)
                .containsExactly("QRS5T67", "BCD3E45", "RST4U56");
        assertThat(registrosDlt).allSatisfy(record -> {
            assertThat(record.value()).contains("\"marca\":\"Fiat\"");
            assertThat(header(record, KafkaHeaders.EXCEPTION_MESSAGE)).contains("marca Fiat nao permitida");
        });

        // o consumer do topico 'mensagens' processou os aprovados e nunca recebeu um Fiat
        for (Veiculo aprovado : aprovados) {
            verify(consumer, timeout(10_000)).process(jsonMapper.writeValueAsString(aprovado));
        }
        for (Veiculo reprovado : reprovados) {
            verify(consumer, after(1_000).never()).process(jsonMapper.writeValueAsString(reprovado));
        }
    }

    @Test
    void endpointEnviaTodosEConsumerDesviaFiatParaDltViaRetryableTopic() {
        // marca a posicao atual do DLT para ler somente o que este teste gerar
        long inicioDlt = fimDoTopico(dltTopic);

        // o endpoint publica as 20 linhas no topico 'mensagens' (inclusive os Fiat)
        List<Veiculo> veiculos = veiculosController.enviarVeiculos();
        assertThat(veiculos).hasSize(20);

        // o consumer reprova os Fiat e o @RetryableTopic os publica no DLT
        List<String> placasFiat = List.of("QRS5T67", "BCD3E45", "RST4U56");
        List<ConsumerRecord<String, String>> registrosDlt = lerDesde(dltTopic, inicioDlt, placasFiat.size());

        assertThat(registrosDlt).extracting(ConsumerRecord::key)
                .containsExactlyInAnyOrderElementsOf(placasFiat);
        assertThat(registrosDlt).allSatisfy(record -> {
            assertThat(record.value()).contains("\"marca\":\"Fiat\"");
            assertThat(header(record, KafkaHeaders.EXCEPTION_MESSAGE)).contains("marca Fiat nao permitida");
        });

        // VeiculoInvalidoException esta no 'exclude': 1 tentativa so, sem passar pelo topico de retry
        for (Veiculo fiat : veiculos.stream().filter(v -> v.marca().equals("Fiat")).toList()) {
            verify(consumer, after(1_000).times(1)).process(jsonMapper.writeValueAsString(fiat));
        }

        // o @DltHandler recebeu cada mensagem do DLT
        verify(consumer, timeout(10_000).atLeast(placasFiat.size())).dlt(any(), anyString());
    }

    private long fimDoTopico(String topico) {
        TopicPartition particao = new TopicPartition(topico, 0);
        try (Consumer<String, String> leitor =
                     consumerFactory.createConsumer("fim-test-" + UUID.randomUUID(), null)) {
            return leitor.endOffsets(List.of(particao)).get(particao);
        }
    }

    /** Le do topico (particao unica) a partir do offset informado, ate encontrar a quantidade esperada. */
    private List<ConsumerRecord<String, String>> lerDesde(String topico, long offsetInicial, int quantidade) {
        List<ConsumerRecord<String, String>> encontrados = new ArrayList<>();
        TopicPartition particao = new TopicPartition(topico, 0);
        long limite = System.nanoTime() + Duration.ofSeconds(15).toNanos();

        try (Consumer<String, String> leitor =
                     consumerFactory.createConsumer("leitor-test-" + UUID.randomUUID(), null)) {
            leitor.assign(List.of(particao));
            leitor.seek(particao, offsetInicial);

            while (encontrados.size() < quantidade && System.nanoTime() < limite) {
                leitor.poll(Duration.ofMillis(500)).forEach(encontrados::add);
            }
        }
        return encontrados;
    }

    /**
     * Le do topico (particao unica) exatamente os registros enviados neste teste,
     * usando os offsets retornados pelo producer. Assim mensagens de outros testes sao ignoradas.
     */
    private List<ConsumerRecord<String, String>> lerRegistrosEnviados(String topico,
                                                                      List<SendResult<String, String>> enviados) {
        List<Long> offsets = enviados.stream().map(r -> r.getRecordMetadata().offset()).toList();
        List<ConsumerRecord<String, String>> encontrados = new ArrayList<>();
        if (offsets.isEmpty()) {
            return encontrados;
        }

        TopicPartition particao = new TopicPartition(topico, 0);
        long limite = System.nanoTime() + Duration.ofSeconds(15).toNanos();

        try (Consumer<String, String> leitor =
                     consumerFactory.createConsumer("leitor-test-" + UUID.randomUUID(), null)) {
            leitor.assign(List.of(particao));
            leitor.seek(particao, offsets.getFirst());

            while (encontrados.size() < offsets.size() && System.nanoTime() < limite) {
                leitor.poll(Duration.ofMillis(500)).forEach(record -> {
                    if (offsets.contains(record.offset())) {
                        encontrados.add(record);
                    }
                });
            }
        }
        return encontrados;
    }

    private static String header(ConsumerRecord<String, String> record, String nome) {
        return new String(record.headers().lastHeader(nome).value(), StandardCharsets.UTF_8);
    }
}
