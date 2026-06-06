package anand.learn;

import anand.learn.service.StockClientService;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class GrpcProtobufClientApplication implements CommandLineRunner {
	private final StockClientService stockClientService;

	public GrpcProtobufClientApplication(StockClientService stockClientService){
		this.stockClientService = stockClientService;
	}
	public static void main(String[] args) {
		SpringApplication.run(GrpcProtobufClientApplication.class, args);
	}

	@Override
	public void run(String... args) throws Exception {
		System.out.println("gRPC client response : "+stockClientService.getStockPrice("GOOGL"));
		//stockClientService.subscribeStockPrice("GOOGL");
		//stockClientService.placeBulkOrder();
		stockClientService.startLiveTrading();
	}
}
