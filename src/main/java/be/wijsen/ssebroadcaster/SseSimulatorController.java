package be.wijsen.ssebroadcaster;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;



@RestController
@CrossOrigin(origins = "*", allowedHeaders = "*")
public class SseSimulatorController {

	@Autowired
	SseSimulatorService sseSimulatorService;
	
	DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
	
    @GetMapping(path="/simulator/start/{type}")
    private Object start(@PathVariable String type) {
    	System.out.println("\n"+LocalDateTime.now().format(formatter)+" : INCOMING REQUEST  to START Simulator");
    	sseSimulatorService.startThread(type);
    	return "Thread Started";
    }
    
    @GetMapping(path="/simulator/stop")
    private Object stop() {
    	System.out.println("\n"+LocalDateTime.now().format(formatter)+" : INCOMING REQUEST  to STOP Simulator");
    	sseSimulatorService.stopThreads();
    	return "Threads Stopped";
    }
  
}
