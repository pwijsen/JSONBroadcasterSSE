package be.wijsen.ssebroadcaster;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.netty.channel.ChannelOption;
import io.netty.handler.timeout.ReadTimeoutHandler;
import io.netty.handler.timeout.WriteTimeoutHandler;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;



@Service
public class SseSimulatorService {

	
	
	ArrayList<SseSimulatorThread> threads=new ArrayList<SseSimulatorThread>(); 
	
	public void startThread(String type) {
		System.out.println("New Thread started");
		SseSimulatorThread thread=new SseSimulatorThread();
		thread.setType(type);
		threads.add(thread);
		thread.start();
	}
	
	public void stopThreads() {
		for (SseSimulatorThread thread : threads) {
			thread.stopRunning();
		}
	}
	
	
}
