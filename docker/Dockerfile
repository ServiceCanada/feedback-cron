# GLiNER INT8 ONNX bundle, pinned to a Hugging Face commit. ADD --checksum fails the build on a
# sha256 mismatch. GLiNER4j loads onnx_quantized/ner_full.onnx as published.
FROM scratch AS gliner-model
ARG GLINER_URL=https://huggingface.co/gravitee-io/gliner4j-gliner2-privacy-filter-PII-multi/resolve/bb451950531679fe8fed2b6a49fd0888cb6e677b
ADD --checksum=sha256:3252efacc68982ae060effaa21397406ab3d1a112e539e99c92c5216889c5e5a ${GLINER_URL}/gliner4j_config.json /gliner/gliner4j_config.json
ADD --checksum=sha256:f6df10ec83bea993035b2dd7c39345a3d4fcf23421c2adb6cb4ffc1e6d1bc4b5 ${GLINER_URL}/tokenizer.json /gliner/tokenizer.json
ADD --checksum=sha256:233beed1f1095cccfc7907cde31a8d90a0c6aa4fdfaf6493f8e55fd162e81ae6 ${GLINER_URL}/tokenizer_config.json /gliner/tokenizer_config.json
ADD --checksum=sha256:83845c5e5b933eef37a1007dc790875b44b909e138974a3de307d57eaa41e338 ${GLINER_URL}/onnx_quantized/ner_full.onnx /gliner/onnx_quantized/ner_full.onnx

# docker-compose builds this stage. The runtime stage below stays the default target.
FROM maven:3.9.15-eclipse-temurin-21 AS dev
COPY --from=gliner-model /gliner/ /opt/gliner/
ENV GLINER_MODEL_PATH=/opt/gliner

FROM eclipse-temurin:21.0.13.1_2-jre
RUN mkdir -p /app
COPY --from=gliner-model /gliner/ /opt/gliner/
ENV GLINER_MODEL_PATH=/opt/gliner
COPY target/pagefeedback-cj-1.0.0-SNAPSHOT.jar /app/app.jar
# ONNX holds the model outside the heap. 768m leaves room under the 2Gi pod limit.
ENV JAVA_OPTS="-Xmx768m"
ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar /app/app.jar"]
