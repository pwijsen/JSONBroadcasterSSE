package be.wijsen.ssebroadcaster;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.web.reactive.function.client.WebClient;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.netty.channel.ChannelOption;
import io.netty.handler.timeout.ReadTimeoutHandler;
import io.netty.handler.timeout.WriteTimeoutHandler;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;

public class SseSimulatorThread extends Thread{
	
	
	private String broadCastURL="http://localhost:7000/push";
	private WebClient brokerClient;
	private String channelName="PCO"; 
		
	String type;
	boolean isRunning=false;
	Random r = new Random();
	
	private ObjectMapper objectMapper = new ObjectMapper();
	DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
	
	
	public void run(){
		
		brokerClient=createWebClient(broadCastURL,1000);
		
	       System.out.println("My simulation thread started");
	       isRunning=true;
	    	while(isRunning) {
	    		try {
	    			double d=getRandomNumber(18,21,2);
	    			double c=0;
	    			if(type.equals("HARDNESS"))c=getRandomNumber(0, 99, 0);
					sendMessage(c,d);
		    		sleepRunning(4000);
		    		
		    		if(type.equals("WEIGHT")) { //move back to 0;
			    		sendMessage(c,0.0);
			    		sleepRunning(4000);
		    		}
	    		} catch (JsonProcessingException e) {
					// TODO Auto-generated catch block
					e.printStackTrace();
				}
	    	}
	    	
	    	System.out.println("Thread Stopped");
	}
	
	
	private WebClient createWebClient(String URL,int timeOut) {
		HttpClient httpClient = HttpClient.create()
				.option(ChannelOption.CONNECT_TIMEOUT_MILLIS, timeOut)
				.responseTimeout(Duration.ofMillis(timeOut))
				.doOnConnected(conn -> conn.addHandlerLast(new ReadTimeoutHandler(timeOut, TimeUnit.MILLISECONDS))
				.addHandlerLast(new WriteTimeoutHandler(timeOut, TimeUnit.MILLISECONDS)));

		WebClient client = WebClient.builder()
				.baseUrl(URL)
				.defaultHeader(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
				.defaultUriVariables(Collections.singletonMap("url", URL))
				.clientConnector(new ReactorClientHttpConnector(httpClient)).build();

		return client;
	}
	
	private void sendToBroker(Object object) throws JsonProcessingException {
		// System.out.println("POSTING START Change of "+stockRef+ " to Broker");
		String objetcAsString = objectMapper.writeValueAsString(object);
		String result;
		try {
			result = brokerClient.post() //This is a POST call to the WebClient
			    .uri("/"+channelName)
			    .body(Mono.just(objetcAsString), String.class)
			    .retrieve()
			    .bodyToMono(String.class)
			    .block();
		} catch (Exception e) {
			result = "WEBBROKER ERROR connecting to "+broadCastURL+". Broker did not reply.";
			//e.printStackTrace();
		}

		System.out.println("\n   REPLY received from broadcast radio "+broadCastURL+" :\n   "+result);

	}
	
	public void sendMessage( double counter,double value) throws JsonProcessingException {
		
		String message="";
		
		if(type.equals("TEST"))message=LocalDateTime.now().format(formatter)+" Sending value "+value+" !";
		if(type.equals("WEIGHT"))message="{\"__type\":\"NotificationMessage\",\"Header\":{\"__type\":\"Header\",\"Name\":\"1dd23ec8-22f4-4dd4-b05b-3fa1b97642c2\",\"Description\":\"1dd23ec8-22f4-4dd4-b05b-3fa1b97642c2\",\"Destination\":\"d613bd7a-e900-4cb3-81d7-62bec75796cc\",\"CreatedDate\":\"2022-12-23T12:57:25.8482057Z\",\"ID\":\"0ea7827b-39b5-4859-a68e-7998af0a7241\",\"Status\":1},\"Body\":{\"__type\":\"Body\",\"Values\":[{\"__type\":\"ValuesItem\",\"name\":\"WEIGHT\",\"type\":\"DOUBLE\",\"quality\":\"Good\",\"lastChangeDate\":\"2022-12-23T12:57:25.493677Z\",\"Value\":\""+value+"\"},{\"__type\":\"ValuesItem\",\"name\":\"UOM\",\"type\":\"STRING\",\"quality\":\"Good\",\"lastChangeDate\":\"2022-12-23T12:57:25.493677Z\",\"Value\":\"g\"}]},\"Faults\":[]}";
		if(type.equals("HARDNESS"))message="{\"__type\":\"NotificationMessage\",\"Header\":{\"__type\":\"Header\",\"Name\":\"edb21c73-f157-490a-94bb-757884a55697\",\"Description\":\"edb21c73-f157-490a-94bb-757884a55697\",\"Destination\":\"7d18f89a-9c81-4c0b-af7b-339d5e9e4a3b\",\"CreatedDate\":\"2023-03-21T10:09:55.1834112Z\",\"ID\":\"fdd9bd3f-310a-40db-8e6f-0f57224da859\",\"Status\":1},\"Body\":{\"__type\":\"Body\",\"Values\":[{\"__type\":\"ValuesItem\",\"name\":\"COUNTER\",\"type\":\"INTEGER\",\"quality\":\"Good\",\"lastChangeDate\":\"2023-03-21T10:09:54.9079038Z\",\"Value\":\""+counter+"\"},{\"__type\":\"ValuesItem\",\"name\":\"HARDNESS\",\"type\":\"DOUBLE\",\"quality\":\"Good\",\"lastChangeDate\":\"2023-03-21T10:09:54.9079038Z\",\"Value\":\""+value+"\"},{\"__type\":\"ValuesItem\",\"name\":\"TYPE\",\"type\":\"STRING\",\"quality\":\"None\",\"lastChangeDate\":\"0001-01-01T00:00:00\",\"Value\":\"IPCHardnessTesters\"},{\"__type\":\"ValuesItem\",\"name\":\"UOM\",\"type\":\"STRING\",\"quality\":\"None\",\"lastChangeDate\":\"0001-01-01T00:00:00\",\"Value\":\"N\"}]},\"Faults\":[]}";
		 
		sendToBroker(message);
		System.out.println("Send to SSEBoradcaster :"+message);
		
	}

	
	private double getRandomNumber(int low, int high, int decimals) {
		
		if(decimals==0)return  (double)r.nextInt(high-low);
		
		int low1=low*decimals*10;
		int high1=high*decimals*10;
		
		int result = r.nextInt(high1-low1) + low1;
		double dResult=(double)result;
		double d=dResult/(decimals*10);
		return d;
	}
	
	public void stopRunning() {
		isRunning=false;
	}
	
	
	private void sleepRunning(long msecs) {
		try {
		    Thread.sleep(msecs);
		} catch (InterruptedException e) {
		    e.printStackTrace();
		}
	}


	public void setType(String aType) {
		type=aType;
		
	}
	
}
