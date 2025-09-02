package be.wijsen.ssebroadcaster;

import java.io.IOException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.TreeMap;
import java.util.TreeSet;

import javax.servlet.http.HttpServletRequest;


import org.apache.commons.text.StringEscapeUtils;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;



@RestController
@CrossOrigin(origins = "*", allowedHeaders = "*")
public class JsonsseBrokerController {

	
	//Key is  channel name to group the emitters of one particular domain. Each Emitter is mapped with the client ID for this type
	private TreeMap<String,TreeMap<String, SseEmitter>> emitters = new TreeMap<String,TreeMap<String, SseEmitter>>();  
	private TreeMap<String, LocalDateTime> channelLastIncomingMessage=new TreeMap<String,LocalDateTime>(); //Key is the channelName, Value is the last incoming timestamp on this channel. This is used to see the latest activity.
	
	private boolean doLogging=false;
	private TreeMap<LocalDateTime,BroadcastLogMessage> messageLogging=new TreeMap<LocalDateTime,BroadcastLogMessage>();
	
	DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
	
    @GetMapping(path="/subscribe/{channel}/{connectionid}")
    private SseEmitter createConnection(HttpServletRequest request,@PathVariable String channel,@PathVariable String connectionid) {
    	
    	System.out.print("\n"+LocalDateTime.now().format(formatter)+" : INCOMING SUBSCRIPTION REQUEST  for channel "+channel+" - connectionId:"+connectionid);
    	//System.out.println("START createConnection "+LocalTime.now());
    	
    	SseEmitter emitter = new SseEmitter(-1L); //no timeout
    	getChannelEmitters(channel).put(connectionid ,emitter);
        
    	System.out.println(" ... Connected Successfully !!!");
    	
        return emitter;
    }
    
    
    private TreeMap<String, SseEmitter> getChannelEmitters(String channel) {
    	TreeMap<String, SseEmitter> channelEmitters=emitters.get(channel);
    	if(channelEmitters==null) { //First time this channel is used
    		channelEmitters=new TreeMap<String, SseEmitter>();
    		emitters.put(channel, channelEmitters); 
    	}
    	return channelEmitters;
    }


	//Two things happen here :
    //1: Update of all the registered browsers
    //2: Cleanup of all the emitters (remove the dead ones)
    @PostMapping(path="/push/{channel}",consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    private Object sendEvents(@PathVariable String channel,@RequestBody Object jsonObject, HttpServletRequest request) throws IOException {
    	System.out.println("\n"+LocalDateTime.now().format(formatter) + " RECEIVED Request to Broadcast on channel '"+channel+"'.  Object :\n"+jsonObject);
//    	String s1=request.getAuthType();
//    	String s2=request.getCharacterEncoding();
//    	String s3=request.getContentType();
//    	String s4=request.getContextPath();
//    	String s5=request.getLocalAddr();
//    	String s6=request.getLocalName();
//    	String s7=request.getMethod();
//    	String s8=request.getPathInfo();
//    	String s9=request.getPathTranslated();
//    	String s10=request.getProtocol();
//    	String s11=request.getQueryString();
//    	String s12=request.getRemoteAddr();
//    	String s13=request.getRemoteHost();
//    	String s14=request.getRemoteUser();
//    	String s15=request.getRequestedSessionId();
//    	String s16=request.getRequestURI();
//    	String s17=request.getServerName();
//    	String s18=request.getServletPath();
//    	int s19=request.getServerPort();
//    	
//    	System.out.print("HTTPRequest Values : 1 : "+s1);
//    	System.out.print(" ,2 : "+s2);
//    	System.out.print(" ,3 : "+s3);
//    	System.out.print(" ,4 : "+s4);
//    	System.out.print(" ,5 : "+s5);
//    	System.out.print(" ,6 : "+s6);
//    	System.out.print(" ,7 : "+s7);
//    	System.out.print(" ,8 : "+s8);
//    	System.out.print(" ,9 : "+s9);
//    	System.out.print(" ,10 : "+s10);
//    	System.out.print(" ,11 : "+s11);
//    	System.out.print(" ,12 : "+s12);
//    	System.out.print(" ,13 : "+s13);
//    	System.out.print(" ,14 : "+s14);
//    	System.out.print(" ,15 : "+s15);
//    	System.out.print(" ,16 : "+s16);
//    	System.out.print(" ,17 : "+s17);
//    	System.out.print(" ,18 : "+s18);
//    	System.out.println(" ,19 : "+s19);
    	
    	
    	
    	channelLastIncomingMessage.put(channel, LocalDateTime.now());
    	TreeMap<String, SseEmitter> channelEmitters=getChannelEmitters(channel);
    	
//    	System.out.println("\n"+LocalDateTime.now().format(formatter)+" INCOMING BROADCAST REQUEST from "+request.getRemoteHost()+" to channel "+channel+" (This Channel subscriber qty:"+channelEmitters.size()+"/Total subscribers(s) qty:"+emitters.size()+". ");
//    	System.out.println("JSON OBJECT RECEIVED : "+jsonObject);
    	
    	    	
    	TreeSet<String> failedClientIDs = new TreeSet<String>(); //Required because removal from active used collection is impossible
    	
    	 //There are clients connected to this subject
    		BroadcastLogMessage logMessage=new BroadcastLogMessage();
    		if(doLogging) messageLogging.put(LocalDateTime.now(),logMessage);
    		logMessage.channel=channel;
    		logMessage.jsonsseMessage=jsonObject;
    		logMessage.receivedFrom=request.getLocalAddr();
    		
    		int c=1;
    		for(String clientId:channelEmitters.keySet()) {
    			SseEmitter emitter=channelEmitters.get(clientId);
	            try {
	            	System.out.println("START Emitter linked to client "+clientId);
	                emitter.send(jsonObject);
	                System.out.println("Emitter "+c+". DONE sending to "+clientId);
	                c++;
	                logMessage.activeListeners.add(clientId);
	            } catch (IOException e) {
	            	System.out.println("WARNING : IOException from client "+clientId+". Message:"+e.getMessage()+". Closing this on the server side.");
	            	//e.printStackTrace();
	                emitter.completeWithError(e);
	                failedClientIDs.add(clientId);
	            }
    		}
    		
	        for(String id:failedClientIDs) { //Remove the one that returned an error
	        	System.out.println("Removing Connection "+id);
	        	channelEmitters.remove(id);
	        }
	        
	        
	        if(channelEmitters.isEmpty())emitters.remove(channel); //remove the channel if topic has no client connections
    	
        JsonsseMessage msg=new JsonsseMessage();
        String IS_ARE="are";
        String S="s";
        if(channelEmitters.size()==1) {
        	IS_ARE="is";
        	S="";
        }
        msg.Message="Thank you. Your message is broadcasted on channel "+channel+". FYI : There "+IS_ARE+" currently "+channelEmitters.size()+" subscriber"+S+" listening to this channel.";
        
        System.out.println("END BROADCASTING MESSAGE.");
        
        return msg;
    	
    }
    
    @GetMapping(path="/subscribers")
    private Object list() {
    	return emitters;
    }
    
    @GetMapping(path="/channels")
    private Object listChannel() {
    	return channelLastIncomingMessage;
    }
    
    @GetMapping(path="/logging/get")
    private Object getLogging() {
    	return messageLogging;
    }
    
    @GetMapping(path="/logging/clear")
    private Object clearLogging() {
    	messageLogging.clear();
    	return "Logging Cleared";
    }
    
    @GetMapping(path="/logging/switch")
    private Object swithcLogging() {
    	doLogging=!doLogging;
    	return "Logging status switched to "+doLogging;
    }
   
    @GetMapping(path="/hello")
    private Object replyHello() {
    	return "Hello";
    }
   
    
    @GetMapping(path="/help")
    private Object getDoc() {
    	String s=new String();
    	s=s+"<p>";
    	s=s+"Lifebit                           : GET  ../hello<br />";
    	s=s+"Post to a channel                 : POST  ../push/{channel}<br />";
    	s=s+"Subscribe to channel              : GET   ../subscribe/{channel}/{connectionid}<br />";
    	s=s+"Get current subscribers           : GET   ../subscribers<br />";
    	s=s+"Get list of available channels + timestamp of the last broadcast : GET   ../channels<br />";
    	s=s+"Get logged message : GET   ../logging/get<br />";
    	s=s+"Clear logged message : GET   ../logging/clear<br />";
    	s=s+"Switch logging On or Off: GET   ../logging/switch<br />";
    	s=s+"</p>";
    	
    	return s;
    }
    	
    
	
}
