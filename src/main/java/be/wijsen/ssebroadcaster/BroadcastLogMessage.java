package be.wijsen.ssebroadcaster;

import java.time.LocalDateTime;
import java.util.ArrayList;

public class BroadcastLogMessage {

	public LocalDateTime timestamp=LocalDateTime.now();
	public String channel;
	public Object jsonsseMessage;
	public String receivedFrom;
	public ArrayList<String> activeListeners=new ArrayList<String>();
	
}
