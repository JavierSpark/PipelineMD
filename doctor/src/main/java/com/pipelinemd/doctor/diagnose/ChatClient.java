package com.pipelinemd.doctor.diagnose;

import java.util.List;

/** A chat model. Returns the assistant's reply text for a conversation. */
public interface ChatClient {
    record Message(String role, String content) {}

    String model();

    String complete(List<Message> messages) throws Exception;
}
