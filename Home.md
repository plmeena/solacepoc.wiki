Welcome to the solacepoc wiki!

VISIBILITY SUBSCRIPTION MANAGER
-------------------------
	package com.solacesystems.jcsmp.samples.introsamples.jpm.solace;

	import java.io.IOException;
	import java.io.StringReader;
	import java.util.ArrayList;
	import java.util.List;
	import java.util.concurrent.CountDownLatch;

	import javax.json.Json;
	import javax.json.JsonException;
	import javax.json.stream.JsonParser;
	import javax.json.stream.JsonParser.Event;

	import com.solacesystems.jcsmp.BytesXMLMessage;
	import com.solacesystems.jcsmp.CapabilityType;
	import com.solacesystems.jcsmp.ClientName;
	import com.solacesystems.jcsmp.JCSMPException;
	import com.solacesystems.jcsmp.JCSMPFactory;
	import com.solacesystems.jcsmp.JCSMPProperties;
	import com.solacesystems.jcsmp.JCSMPSession;
	import com.solacesystems.jcsmp.JCSMPStreamingPublishEventHandler;
	import com.solacesystems.jcsmp.TextMessage;
	import com.solacesystems.jcsmp.Topic;
	import com.solacesystems.jcsmp.XMLMessageConsumer;
	import com.solacesystems.jcsmp.XMLMessageListener;
	import com.solacesystems.jcsmp.XMLMessageProducer;
	import com.solacesystems.jcsmp.samples.introsamples.jpm.constants.ApplicationConstants;
	import com.solacesystems.jcsmp.samples.introsamples.jpm.util.SolaceUtil;
	import com.solacesystems.jcsmp.samples.introsamples.jpm.visibility.VisibilityServiceAgent;

	/**
	 * VisibilitySubscriptionManager- Manager handling the OBO subscription for the clients by utilizing visibility
	 * service to check access control on GWM ID
	 */
	public class VisibilitySubscriptionManager 
	{

		final CountDownLatch latch = new CountDownLatch(10);



		/**
		 * Connect to VMR,
		 * listen for OBO subscribers on OBO subscription topic
		 * Check the client access from Visibility Service and allow subscription
		 * 
		 * @param args - the command line arguments passed into the program
		 * @throws JCSMPException
		 * @throws IOException
		 * @throws InterruptedException
		 */
		public void run(String... args) throws JCSMPException 
		{ 
			System.out.println("VisibilitySubscriptionManager initializing...");

			final String solaceRouter =args.length>0? args[0]:ApplicationConstants.SOLACE_VMR_HOST;
			final String vpn = args.length>1? args[1]:ApplicationConstants.SOLACE_MESSAGE_VPN;
			final String user =args.length>2? args[2]:ApplicationConstants.SOLACE_OBO_USER;
			final String pw = "default";
			final String oBOSubscriptionManagersWellKnownTopic =ApplicationConstants.OBO_SUB_MANAGER_TOPIC;
			
			final JCSMPProperties properties =SolaceUtil.getJCSMPProperties(solaceRouter, vpn, user, pw);
			
			final JCSMPSession session =  JCSMPFactory.onlyInstance().createSession(properties);


			session.connect();

			// lets check the capabilities of this session and ensure that the client username
			// which was used to connect has the 'subscription manager' property enabled.
			if (!session.isCapable(CapabilityType.SUBSCRIPTION_MANAGER)) {
				System.out.println("This agent's client username '" + user + "' must have 'subscription manager' enabled.");
				System.exit(0);
			}

			/** Anonymous inner-class for handling publishing events */
			final XMLMessageProducer prod = session.getMessageProducer(new JCSMPStreamingPublishEventHandler() {
				public void responseReceived(String messageID) {
					System.out.println("Producer received response for msg: " + messageID);
				}
				public void handleError(String messageID, JCSMPException e, long timestamp) {
					System.out.printf("Producer received error for msg: %s@%s - %s%n",
							messageID,timestamp,e);
				}
			});
			/** Anonymous inner-class for handling incoming messages */
			final XMLMessageConsumer cons = session.getMessageConsumer(new XMLMessageListener() {
				public void onReceive(BytesXMLMessage msg) {
					if (msg instanceof TextMessage) {
						TextMessage txtMsg = (TextMessage) msg;

						try {

							ClientName clientName = JCSMPFactory.onlyInstance().createClientName(txtMsg.getSenderId());

							List<String> requestedGwmIds = new ArrayList<String>();
							JsonParser parser = Json.createParser(new StringReader(txtMsg.getText()));


							Event event;
							while (parser.hasNext()) {
								event = parser.next();
								if(event == Event.START_ARRAY){
									while ((event = parser.next()) == Event.VALUE_STRING) {
										requestedGwmIds.add(parser.getString());
									}
									System.out.printf("Found the following IDs: %s%n",requestedGwmIds);
									break;
								}
							}
							String topic = msg.getDestination().getName();
							String sid = topic.split("\\/")[3].replace(">", "");

							List<String> allowedGwmClientds=performVisibilityEmployeeCheck(sid, requestedGwmIds);

							String replyText="";
							for (String gwmClientId : allowedGwmClientds) {
								String topicName= String.format(ApplicationConstants.MESSAGE_PUB_SUB_TOPIC,gwmClientId);
								// make the subscription on behalf of the client. 
								ClientName clientNameObject = JCSMPFactory.onlyInstance().createClientName(clientName.getName());
								Topic requestedTopic = JCSMPFactory.onlyInstance().createTopic(topicName);

								try {
									session.addSubscription(clientNameObject, requestedTopic, JCSMPSession.WAIT_FOR_CONFIRM);
									System.out.println("The subscription has been successfully made on the router.");
								} catch (JCSMPException e) {
									replyText = "ERROR: "+gwmClientId+" " + e.getMessage();
								}

								replyText=replyText.concat(", "+gwmClientId);

								// this is where we would check with an external data source to confirm if the client is entitled 
								// to the requested topic
								System.out.printf("TextMessage received: from client '%s for topic %s\n",clientName, topicName);

							}
							// send the reply to the client
							TextMessage reply = JCSMPFactory.onlyInstance().createMessage(TextMessage.class);
							reply.setText(replyText);
							prod.sendReply(txtMsg, reply);

							// trigger the main thread
							latch.countDown();
						} catch (JCSMPException | IOException e) {
							e.printStackTrace();
						}

					} 
				}
				public void onException(JCSMPException e) {
					System.out.printf("Consumer received exception: %s%n",e);
				}
			});
			cons.start();
			System.out.println("Consumer and producer created...");

			// subscribe to 'obo', the topic which this agent will accept requests on.
			JCSMPFactory fact = JCSMPFactory.onlyInstance();
			final Topic agentServiceTopic = fact.createTopic(oBOSubscriptionManagersWellKnownTopic);
			session.addSubscription(agentServiceTopic, true);

			// lets just wait until we've processed a message. 
			try {
				latch.await(); // block here until message received, and latch will flip
			} catch (InterruptedException e) {
				System.out.println("I was awoken while waiting");
			}        
			// and then exit
			session.closeSession();
			System.out.println("Exiting.");
		}


		private List<String> performVisibilityEmployeeCheck(String sid, List<String> requestedGwmIds) throws IOException {


			String response;

			System.out.printf("Requesting Visibility service for: %s%n",requestedGwmIds);
			response = VisibilityServiceAgent.getVisibility(ApplicationConstants.VISIBILITY_SERVICE_URL, sid, requestedGwmIds);
			System.out.printf("Response from Visibility service : %s%n",response);

			List<String> allowedGwmIds = new ArrayList<String>();
			System.out.printf("Attempting to parse result: %s%n",response);
			JsonParser parser = Json.createParser(new StringReader(response));	
			if (parser.next() != Event.START_ARRAY) {
				throw new JsonException("expecting an array in Visibility reponse");
			}
			while (parser.next() == Event.VALUE_STRING) {
				allowedGwmIds.add(parser.getString());
			}
			return allowedGwmIds;
		}

		/**
		 * VisibilitySubscriptionManager program to illustrate how a Subscription Manager 
		 * can be implemented.
		 * @param args
		 * @throws JCSMPException
		 */
		public static void main(String... args) throws JCSMPException 
		{
			VisibilitySubscriptionManager me = new VisibilitySubscriptionManager();
			me.run(args);
		}
	}  


---------------------------------------------------------------------------

CLIENT
-------------------------------

    	package com.solacesystems.jcsmp.samples.introsamples.jpm.solace;


	import java.io.IOException;

	import com.solacesystems.jcsmp.BytesXMLMessage;
	import com.solacesystems.jcsmp.JCSMPException;
	import com.solacesystems.jcsmp.JCSMPFactory;
	import com.solacesystems.jcsmp.JCSMPProperties;
	import com.solacesystems.jcsmp.JCSMPRequestTimeoutException;
	import com.solacesystems.jcsmp.JCSMPSession;
	import com.solacesystems.jcsmp.JCSMPStreamingPublishEventHandler;
	import com.solacesystems.jcsmp.Requestor;
	import com.solacesystems.jcsmp.TextMessage;
	import com.solacesystems.jcsmp.Topic;
	import com.solacesystems.jcsmp.XMLMessageConsumer;
	import com.solacesystems.jcsmp.XMLMessageListener;
	import com.solacesystems.jcsmp.XMLMessageProducer;
	import com.solacesystems.jcsmp.samples.introsamples.jpm.constants.ApplicationConstants;
	import com.solacesystems.jcsmp.samples.introsamples.jpm.util.JsonDataUtil;
	import com.solacesystems.jcsmp.samples.introsamples.jpm.util.SolaceUtil;

	/**
	 *  @author Prabhu Lal Meena
	 *  This Client will request subscription with SID and GWM IDs to OBO subscription topic
	 *  Client will be subscribed to permitted GMW Id topics
	 */

	public class Client 
	{


		/**
		 * Connect to VMR
		 * Request subscription for provided GWM Ids
		 * Listen to published messages for allowed topics
		 * 
		 * @param args - the command line arguments passed into the program
		 * @throws JCSMPException
		 * @throws IOException
		 * @throws InterruptedException
		 */
		public void run(String... args) throws JCSMPException, IOException { 
			System.out.println("Client initializing...");
			if (args.length < 1) {
				throw new IllegalArgumentException("You must pass in the client SID as " + 
						"the only command line argument.");
			}
			final String sid =args[0];
			final String solaceRouter =args.length>3? args[1]:ApplicationConstants.SOLACE_VMR_HOST;
			final String vpn = args.length>3? args[2]:ApplicationConstants.SOLACE_MESSAGE_VPN;
			final String user =args.length>3? args[3]:ApplicationConstants.SOLACE_SUB_USER;
			final String pw = "default";
			final String oboAgentsWellKnownTopic =  String.format(ApplicationConstants.OBO_SUB_CLIENT_TOPIC,sid);;

			// Create a JCSMP Session
			final JCSMPProperties properties =SolaceUtil.getJCSMPProperties(solaceRouter, vpn, user, pw);


			final JCSMPSession session =  JCSMPFactory.onlyInstance().createSession(properties);
			session.connect();

			@SuppressWarnings("unused")
			XMLMessageProducer prod = session.getMessageProducer(new JCSMPStreamingPublishEventHandler() {
				public void responseReceived(String messageID) {
					System.out.println("Producer received response for msg: " + messageID);
				}
				public void handleError(String messageID, JCSMPException e, long timestamp) {
					System.out.printf("Producer received error for msg: %s@%s - %s%n",
							messageID,timestamp,e);
				}
			});

			final XMLMessageConsumer cons = session.getMessageConsumer(new XMLMessageListener() {
				// this method called by the Solace API when messages arrive
				public void onReceive(BytesXMLMessage msg) {

					System.out.println("=================Recieved Message from sender :"+msg.getSenderId()+"=============\n");
					if (msg instanceof TextMessage) {
						TextMessage txtMsg = (TextMessage) msg;
						String text = txtMsg.getText();
						System.out.println(text+"\n");
					}
				}
				public void onException(JCSMPException e) {
					System.out.printf("Consumer received exception: %s%n",e);
				}
			});
			cons.start();
			System.out.println("Consumer and producer created...");


			final Topic topic = JCSMPFactory.onlyInstance().createTopic(oboAgentsWellKnownTopic);

			TextMessage  textMessage = JCSMPFactory.onlyInstance().createMessage(TextMessage .class);
			textMessage.setText(JsonDataUtil.getGwmClientIds());

			String myClientName = (String) session.getProperty(JCSMPProperties.CLIENT_NAME);
			textMessage.setSenderId(myClientName);

			System.out.printf("Connected. About to send request '%s' to topic '%s'...%n", JsonDataUtil.getGwmClientIds(),topic.getName());


			Requestor requestor = session.createRequestor();
			try {
				TextMessage responseMsg = (TextMessage) requestor.request(textMessage, 5000, topic);
				if (responseMsg != null) {
					if (responseMsg instanceof TextMessage) {
						System.out.println("recieved a reply: " + responseMsg.dump());
						System.out.println("Check the router to see your subscription to '" + JsonDataUtil.getGwmClientIds() + "'.");
						System.out.println("Press <return> to exit.");
						System.in.read();
					}
				}
			}
			catch (JCSMPRequestTimeoutException ex) {
				System.out.println("No reply was recieved.");
			}
			// close up and quit
			session.closeSession();
		}
		/**
		 * Client requesting dynamic topic subscription/OBO
		 * @param args
		 * @throws JCSMPException
		 * @throws IOException
		 */
		public static void main(String... args) throws JCSMPException, IOException 
		{
			Client me = new Client();
			me.run(args);
		}
	}

------------------------------------------------------

TransactionDataPublisher
-----------------------------------
	package com.solacesystems.jcsmp.samples.introsamples.jpm.solace;

	import java.io.IOException;

	import javax.json.JsonArray;

	import com.solacesystems.jcsmp.JCSMPException;
	import com.solacesystems.jcsmp.JCSMPFactory;
	import com.solacesystems.jcsmp.JCSMPProperties;
	import com.solacesystems.jcsmp.JCSMPSession;
	import com.solacesystems.jcsmp.JCSMPStreamingPublishEventHandler;
	import com.solacesystems.jcsmp.TextMessage;
	import com.solacesystems.jcsmp.Topic;
	import com.solacesystems.jcsmp.XMLMessageProducer;
	import com.solacesystems.jcsmp.samples.introsamples.jpm.constants.ApplicationConstants;
	import com.solacesystems.jcsmp.samples.introsamples.jpm.util.JsonDataUtil;
	import com.solacesystems.jcsmp.samples.introsamples.jpm.util.SolaceUtil;

	/**
	 * @author Prabhu Lal Meena
	 * 
	 * Simple transaction data publisher. It will read the data from json file and publish to 
	 * topic "WLTH/GWMCLIENTID/%s" where %s is GWM ID
	 * it will publish data to unique dynamically created topic for each GWM ID
	 * 
	 */

	public class TransactionDataPublisher {


		/**
		 * Initialize the connection with VMR, creates dynamic topic if doesn't exist 
		 * and publish the transaction data 
		 * 
		 * @param args - the command line arguments passed into the program
		 * @throws JCSMPException
		 * @throws IOException
		 * @throws InterruptedException
		 */
		public void run(String... args) throws JCSMPException, IOException, InterruptedException { 
			System.out.println("TransactionDataPublisher initializing...");

			final String solaceRouter =args.length>0? args[0]:ApplicationConstants.SOLACE_VMR_HOST;
			final String vpn = args.length>1? args[1]:ApplicationConstants.SOLACE_MESSAGE_VPN;
			final String user =args.length>2? args[2]:ApplicationConstants.SOLACE_PUB_USER;
			final String pw = "default";
			
			// Retrieve Solace VMR connection properties
			final JCSMPProperties properties = SolaceUtil.getJCSMPProperties(solaceRouter, vpn, user, pw); 

			//Create session and connect to VMR
			final JCSMPSession session =  JCSMPFactory.onlyInstance().createSession(properties);
			session.connect();

			System.out.println("Publisher is connected");

			XMLMessageProducer prod = session.getMessageProducer(new JCSMPStreamingPublishEventHandler() {
				public void responseReceived(String messageID) {
					System.out.println("Producer received response for msg: " + messageID);
				}
				public void handleError(String messageID, JCSMPException e, long timestamp) {
					System.out.printf("Producer received error for msg: %s@%s - %s%n",
							messageID,timestamp,e);
				}
			});

			JsonArray jsonArray=JsonDataUtil.getTxnJsonData();

			for (int i=0;i<jsonArray.size();i++) {
				
				String message=jsonArray.getJsonObject(i).toString();
				String gwmClientId=JsonDataUtil.getGwmClientId(jsonArray.getJsonObject(i));
				String publishOnTopic= String.format(ApplicationConstants.MESSAGE_PUB_SUB_TOPIC,gwmClientId);
				
				final Topic topic = JCSMPFactory.onlyInstance().createTopic(publishOnTopic);

				System.out.println("\nPublishing message--->  " + message + " \n on topic---> " + publishOnTopic);

				TextMessage msg = JCSMPFactory.onlyInstance().createMessage(TextMessage.class);
				msg.setText( message);

				prod.send(msg, topic);

				Thread.sleep(1000);
			}

			System.out.println("\nAll " + jsonArray.size() + " content messages were sent. Exiting.");

		}


		/**
		 * Entry Point
		 * @param args
		 * @throws JCSMPException
		 * @throws IOException
		 * @throws InterruptedException
		 */
		public static void main(String[] args) throws JCSMPException, IOException, InterruptedException {
			TransactionDataPublisher me = new TransactionDataPublisher();
			me.run(args);
		}

	}

--------------------------------------------------------
ApplicationConstants
-------------------------

	package com.solacesystems.jcsmp.samples.introsamples.jpm.constants;

	public class ApplicationConstants {
		public static final String VISIBILITY_SERVICE_URL="https://%s/visibilityrest/api/visibility/check/employee/%s/gwmIds";
		
		public static final String OBO_SUB_MANAGER_TOPIC="WLTH/req/sub_trans/>";
		public static final String OBO_SUB_CLIENT_TOPIC="WLTH/req/sub_trans/%s>";
		public static final String MESSAGE_PUB_SUB_TOPIC="WLTH/GWMCLIENTID/%s/>";
		
		public static final String	SOLACE_VMR_HOST="192.30.153.194";
		public static final String	SOLACE_MESSAGE_VPN="jpm_wealth_poc";
		public static final String SOLACE_OBO_USER="jpm_admin";
		public static final String SOLACE_SUB_USER="jpm_sub";
		public static final String SOLACE_PUB_USER="jpm_pub";
		
		
		public static final String JANUS_USERNAME = "user_sid";
		public static final String JANUS_AUTH_URL = "https://service-token.com/sso/action/login";
		public static final String CRED_VAULT = "45y5j6j";
		public static final String JANUS_LIC_KEY = "565765unmn7i";
		public static final String token="4h5be6u88n67i76in7788";

		public static final String VISIBILITY_HOST="service_host";

	}


-----------------------------------------
Transaction
----------
	package com.solacesystems.jcsmp.samples.introsamples.jpm.entity;

	import java.util.Date;

	public class Transaction {
		private String businessSystem;
		private String deleteIndicator;
		private String entityCode;
		private String accountId;
		private Date systemDate;
		private String reversal;
		private String transactionAssetType;
		private String operationDate;
		private String rubricAccountId;
		private String transactionAmount;
		private Date valueDate;
		private Date expiryDate;
		private String contractTypeId;
		private String originalContractId;
		private String numberOfDays;
		private String baseRate;
		private String interestRate;
		private String margin;
		private String taxRate;
		private String feeRate;
		private String commissionRate;
		private String contractReference;
		private String contractDescription;                             
		private String transactionCurrencyCd;
		public String getBusinessSystem() {
			return businessSystem;
		}
		public void setBusinessSystem(String businessSystem) {
			this.businessSystem = businessSystem;
		}
		public String getDeleteIndicator() {
			return deleteIndicator;
		}
		public void setDeleteIndicator(String deleteIndicator) {
			this.deleteIndicator = deleteIndicator;
		}
		public String getEntityCode() {
			return entityCode;
		}
		public void setEntityCode(String entityCode) {
			this.entityCode = entityCode;
		}
		public String getAccountId() {
			return accountId;
		}
		public void setAccountId(String accountId) {
			this.accountId = accountId;
		}
		public Date getSystemDate() {
			return systemDate;
		}
		public void setSystemDate(Date systemDate) {
			this.systemDate = systemDate;
		}
		public String getReversal() {
			return reversal;
		}
		public void setReversal(String reversal) {
			this.reversal = reversal;
		}
		public String getTransactionAssetType() {
			return transactionAssetType;
		}
		public void setTransactionAssetType(String transactionAssetType) {
			this.transactionAssetType = transactionAssetType;
		}
		public String getOperationDate() {
			return operationDate;
		}
		public void setOperationDate(String operationDate) {
			this.operationDate = operationDate;
		}
		public String getRubricAccountId() {
			return rubricAccountId;
		}
		public void setRubricAccountId(String rubricAccountId) {
			this.rubricAccountId = rubricAccountId;
		}
		public String getTransactionAmount() {
			return transactionAmount;
		}
		public void setTransactionAmount(String transactionAmount) {
			this.transactionAmount = transactionAmount;
		}
		public Date getValueDate() {
			return valueDate;
		}
		public void setValueDate(Date valueDate) {
			this.valueDate = valueDate;
		}
		public Date getExpiryDate() {
			return expiryDate;
		}
		public void setExpiryDate(Date expiryDate) {
			this.expiryDate = expiryDate;
		}
		public String getContractTypeId() {
			return contractTypeId;
		}
		public void setContractTypeId(String contractTypeId) {
			this.contractTypeId = contractTypeId;
		}
		public String getOriginalContractId() {
			return originalContractId;
		}
		public void setOriginalContractId(String originalContractId) {
			this.originalContractId = originalContractId;
		}
		public String getNumberOfDays() {
			return numberOfDays;
		}
		public void setNumberOfDays(String numberOfDays) {
			this.numberOfDays = numberOfDays;
		}
		public String getBaseRate() {
			return baseRate;
		}
		public void setBaseRate(String baseRate) {
			this.baseRate = baseRate;
		}
		public String getInterestRate() {
			return interestRate;
		}
		public void setInterestRate(String interestRate) {
			this.interestRate = interestRate;
		}
		public String getMargin() {
			return margin;
		}
		public void setMargin(String margin) {
			this.margin = margin;
		}
		public String getTaxRate() {
			return taxRate;
		}
		public void setTaxRate(String taxRate) {
			this.taxRate = taxRate;
		}
		public String getFeeRate() {
			return feeRate;
		}
		public void setFeeRate(String feeRate) {
			this.feeRate = feeRate;
		}
		public String getCommissionRate() {
			return commissionRate;
		}
		public void setCommissionRate(String commissionRate) {
			this.commissionRate = commissionRate;
		}
		public String getContractReference() {
			return contractReference;
		}
		public void setContractReference(String contractReference) {
			this.contractReference = contractReference;
		}
		public String getContractDescription() {
			return contractDescription;
		}
		public void setContractDescription(String contractDescription) {
			this.contractDescription = contractDescription;
		}
		public String getTransactionCurrencyCd() {
			return transactionCurrencyCd;
		}
		public void setTransactionCurrencyCd(String transactionCurrencyCd) {
			this.transactionCurrencyCd = transactionCurrencyCd;
		}


	}

-----------------------------------------------------
VisibilityServiceAgent
-----------------
package com.solacesystems.jcsmp.samples.introsamples.jpm.visibility;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Reader;
import java.net.MalformedURLException;
import java.net.URL;
import java.nio.charset.Charset;
import java.security.GeneralSecurityException;
import java.security.cert.X509Certificate;
import java.util.List;
import java.util.Scanner;

import javax.json.Json;
import javax.json.JsonArray;
import javax.json.JsonArrayBuilder;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;

import com.jpmorgan.janus.client.JanusClient;
import com.jpmorgan.janus.client.JanusClientCredential;
import com.jpmorgan.janus.client.JanusClientSession;
import com.solacesystems.jcsmp.samples.introsamples.jpm.constants.ApplicationConstants;
import com.solacesystems.jcsmp.samples.introsamples.jpm.util.HttpUtils.RequestMethod;

/**
 * Visibility Service authenticate the application calling the service and response back with allowed GWM IDs
 * @author Prabhu Lal Meena
 *
 */
public class VisibilityServiceAgent {

	public static final Charset UTF8 = Charset.forName("UTF-8");

	/**
	 * @return- Authentication token for visibility service
	 */
	public static String getJanusToken() {
		
		System.out.println("==============JANUS SERVICE REQUEST STARTS============");

		JanusClientSession clientSession = JanusClient
				.createSession(ApplicationConstants.JANUS_LIC_KEY,
						null, null);
		JanusClientCredential credential = JanusClient.createJanusCredential(ApplicationConstants.JANUS_USERNAME, ApplicationConstants.CRED_VAULT
				.toCharArray());


		try {
			clientSession.authenticate(    
					new URL(ApplicationConstants.JANUS_AUTH_URL),
					true, credential);
			System.out.println("Client session authenticated" );
		} catch (MalformedURLException e) {			

			System.out.println("Failed to get Authentication token from Janus:"+e.getMessage());
		}
		String janustoken = clientSession.getSecurityToken(JanusClientSession.TRUST_LEVEL_HIGH);
		
		System.out.println("***Requested Jauns Token***");
		System.out.println(janustoken);
		
		System.out.println("************************************");
		
		System.out.println("==============JANUS SERVICE REQUEST ENDS============");
		return janustoken;

	}	


	public static String getVisibility(String url, String sId,List<String> gwmClientIds) throws IOException{
		HttpsURLConnection httpConnection = null;

		System.out.println("\n===========REQUEST TO VISIBILITY SERVICE STARTS=============");
		
		System.out.println("Checking Client Visibility for USER:"+sId+" for GWMClients--> "+gwmClientIds);
		try {

			IgnoreSSLClient();

			url=String.format(url,ApplicationConstants.VISIBILITY_HOST,sId);
			URL urlObj = new URL(url);
			httpConnection = (HttpsURLConnection)urlObj.openConnection();
			httpConnection.setRequestMethod(RequestMethod.POST.name());
			httpConnection.setDoOutput(true);
			httpConnection.setConnectTimeout(10000);
			httpConnection.setReadTimeout(300000);  // 5 minutes

			httpConnection.setRequestProperty("Content-Type","application/json");
			httpConnection.setRequestProperty("Accept","application/json");
			httpConnection.setRequestProperty("janus_user","N664204");
			httpConnection.setRequestProperty("janus_user_entitlements","18038");
			httpConnection.setRequestProperty("cookie",VisibilityServiceAgent.getJanusToken());

			httpConnection.connect();
			OutputStreamWriter osWriter = null;
			try {

				
				JsonArrayBuilder builder = Json.createBuilderFactory(null).createArrayBuilder();
				for (String gwmId : gwmClientIds) {
					builder.add(gwmId);
				}
				JsonArray array = builder.build();

				String body=array.toString();
				if (body != null && !body.isEmpty()) {
					osWriter = new OutputStreamWriter(httpConnection.getOutputStream(),UTF8);
					osWriter.write(body);
					osWriter.flush();
					osWriter.close();
				}
				
				String gwmClientIdResonse=streamToString(httpConnection.getInputStream());
				
				System.out.println("VISIBILITY SERVICE Response for SID:"+sId+" is ="+gwmClientIdResonse);

				System.out.println("===========REQUEST TO VISIBILITY SERVICE ENDS=============\n");
				return gwmClientIdResonse;
			} finally {
				try {
					if (osWriter != null) osWriter.close();
				} catch (IOException e) {}
			}
		} catch (Exception e) {
			httpConnection.getErrorStream();
			throw new IOException(e.getMessage()); 
		} 
		
		
	}
	
    private static String streamToString(InputStream stream) {
        Reader reader = new InputStreamReader(new BufferedInputStream(stream),UTF8);
        Scanner scanner = null;
        // saw this method for efficiently reading a Stream to String from StackOverflow... time delta between streaming vs. not is very small now
        try {
            scanner = new Scanner(reader);
            scanner.useDelimiter("\\A");  // scan until "beginning of input boundary"
            String reply = scanner.hasNext() ? scanner.next() : "";
            return reply;
        } finally {
            scanner.close();
        }
    }

	/**
	 * Bypass the java security for Demo/POC
	 * @throws Exception
	 */
	public static void IgnoreSSLClient() throws Exception {

		// Create a trust manager that does not validate certificate chains
		TrustManager[] trustAllCerts = new TrustManager[] { 
				new X509TrustManager() {     
					public java.security.cert.X509Certificate[] getAcceptedIssuers() { 
						return new X509Certificate[0];
					} 
					public void checkClientTrusted( 
							java.security.cert.X509Certificate[] certs, String authType) {
					} 
					public void checkServerTrusted( 
							java.security.cert.X509Certificate[] certs, String authType) {
					}
				} 
		}; 

		// Install the all-trusting trust manager
		try {
			SSLContext sc = SSLContext.getInstance("SSL"); 
			sc.init(null, trustAllCerts, new java.security.SecureRandom()); 
			HttpsURLConnection.setDefaultSSLSocketFactory(sc.getSocketFactory());
		} catch (GeneralSecurityException e) {
			e.printStackTrace();
		} 
	}
	
	
	public static void main(String[] args) {
		System.out.println(getJanusToken());
	}
}

-----------------------------------------------------------------------
SolaceUtil
-------------
package com.solacesystems.jcsmp.samples.introsamples.jpm.util;

import com.solacesystems.jcsmp.JCSMPProperties;

public class SolaceUtil {

	/**
	 * @param args
	 * @return JCSMPProperties- Solace VMR connection properties
	 */
	public static  JCSMPProperties getJCSMPProperties(final String solaceRouter, final String vpn, final String user, final String pw) {

		
		final JCSMPProperties properties = new JCSMPProperties();
		properties.setProperty(JCSMPProperties.HOST, solaceRouter); 
		properties.setProperty(JCSMPProperties.VPN_NAME, vpn);  
		properties.setProperty(JCSMPProperties.USERNAME, user); 
		properties.setProperty(JCSMPProperties.PASSWORD, pw);
		return properties;
	}
}

---------------------------------------------------------------------
JsonDataUtil
--------------

package com.solacesystems.jcsmp.samples.introsamples.jpm.util;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;

import javax.json.Json;
import javax.json.JsonArray;
import javax.json.JsonObject;
import javax.json.JsonReader;

import com.solacesystems.jcsmp.samples.introsamples.jpm.entity.Transaction;

public class JsonDataUtil {
	public static final String JSON_FILE="data/sampletxndata.json";
	public static final String JSON_FILE_GWM_IDS="data/gwmIds.json";

	public static List<Transaction> getTransactionData(){
		
		List<Transaction> transactions=new ArrayList<>();
		
		try {

			JsonArray jsonArray= getTxnJsonData();
			
			 
			for (int i=0;i<jsonArray.size();i++) {
				
				JsonObject txnObject=jsonArray.getJsonObject(i);
				
			
				Transaction txnRec = buildTransactionObject(txnObject);
				

				transactions.add(txnRec);
			}
			
			System.out.println("Found"  +transactions.size()+" transaction data");
			
		} catch (Exception e) {
			System.out.println("Error while reading transaction data:"+e.getMessage());
			e.printStackTrace();
		}


		return transactions;

	}
	
	public static JsonArray getTxnJsonData(){
		JsonArray jsonArray= null;
		try {
			
			System.out.println("Parsing the input transaction data");
			InputStream fis =ClassLoader.getSystemResourceAsStream(JSON_FILE) ;

			//create JsonReader object
			JsonReader jsonReader = Json.createReader(fis);


			//get JsonObject from JsonReader
			JsonObject jsonObject = jsonReader.readObject();
			
			//we can close IO resource and JsonReader now
			jsonReader.close();
			fis.close();


			 jsonArray= jsonObject.getJsonArray("ROI VIEW CONTRACT TRANS");
		} catch (Exception e) {
			System.out.println("Error while reading transaction data:"+e.getMessage());

		}
		
		
		 return jsonArray;
		
	}
	
	
	public static String getGwmClientIds(){
		JsonArray jsonArray= null;
		try {
			
			System.out.println("Parsing the input transaction data");
			InputStream fis =ClassLoader.getSystemResourceAsStream(JSON_FILE_GWM_IDS) ;

			//create JsonReader object
			JsonReader jsonReader = Json.createReader(fis);


			//get JsonObject from JsonReader
			JsonObject jsonObject = jsonReader.readObject();
			
			//we can close IO resource and JsonReader now
			jsonReader.close();
			fis.close();


			 jsonArray= jsonObject.getJsonArray("reqGwmIds");
		} catch (Exception e) {
			System.out.println("Error while reading transaction data:"+e.getMessage());

		}
		
		
		 return jsonArray.toString();
		
	}
	
	public static String getGwmClientId(JsonObject txnObjec){
		
		return GwmIdUtil.getGwmClientId(txnObjec.getString("accountId"));
		
	}
	

	public static Transaction buildTransactionObject(JsonObject txnObject) {
		
		Transaction txnRec=new Transaction();
		
		txnRec.setBusinessSystem(txnObject.getString("businessSystem"));
		txnRec.setDeleteIndicator(txnObject.getString("deleteIndicator"));
		txnRec.setEntityCode(txnObject.getString("entityCode"));
		txnRec.setAccountId(txnObject.getString("accountId"));
		//txnRec.setSystemDate(jsonObject.getDate(" systemDate"));
		txnRec.setReversal(txnObject.getString("reversal"));
		txnRec.setTransactionAssetType(txnObject.getString("transactionAssetType"));
		//txnRec.setAA(jsonObject.getString("operationDate"));
		txnRec.setRubricAccountId(txnObject.getString("rubricAccountId"));
		txnRec.setTransactionAmount(txnObject.getString("transactionAmount"));
		//txnRec.setAA(jsonObject.get(" valueDate"));
		//txnRec.setAA(jsonObject.getDate(" expiryDate"));
		txnRec.setContractTypeId(txnObject.getString("contractTypeId"));
		txnRec.setOriginalContractId(txnObject.getString("originalContractId"));
		txnRec.setNumberOfDays(txnObject.getString("numberOfDays"));
		txnRec.setBaseRate(txnObject.getString("baseRate"));
		txnRec.setInterestRate(txnObject.getString("interestRate"));
		txnRec.setMargin(txnObject.getString("margin"));
		txnRec.setTaxRate(txnObject.getString("taxRate"));
		txnRec.setFeeRate(txnObject.getString("feeRate"));
		txnRec.setCommissionRate(txnObject.getString("commissionRate"));
		txnRec.setContractReference(txnObject.getString("contractReference"));
		txnRec.setContractDescription(txnObject.getString("contractDescription"));                             
		txnRec.setTransactionCurrencyCd(txnObject.getString("transactionCurrencyCd"));
		
		return txnRec;
	}
	
}
-------------------------------------------------------------------------------
HttpUtils
----------

/*
* Copyright 2014-2016 Solace Systems, Inc. All rights reserved.
*
* http://www.solacesystems.com
*
* This source is distributed under the terms and conditions
* of any contract or contracts between Solace Systems, Inc.
* ("Solace") and you or your company. If there are no 
 * contracts in place use of this source is not authorized.
* No support is provided and no distribution, sharing with
* others or re-use of this source is authorized unless 
 * specifically stated in the contracts referred to above.
*
* This product is provided as is and is not supported by Solace 
 * unless such support is provided for under an agreement 
 * signed between you and Solace.
*/

package com.solacesystems.jcsmp.samples.introsamples.jpm.util;
                                                                           
import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Reader;
import java.net.MalformedURLException;
import java.net.URL;
import java.nio.charset.Charset;
import java.security.GeneralSecurityException;
import java.security.cert.X509Certificate;
import java.util.Scanner;

import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;

import com.solacesystems.jcsmp.samples.introsamples.jpm.visibility.VisibilityServiceAgent;

/**
* This class contains some useful methods for performing SEMP HTTP requests,
* as well as other types of requests (GET, POST).
* 
 * @author Aaron Lee
*/
public final class HttpUtils {
	

    public enum RequestMethod {
        GET, HEAD, POST, PUT, PATCH, DELETE, OPTIONS, TRACE;
    }
    
    /**
     * A Singleton reference to the UTF-8 charset.
     */
    public static final Charset UTF8 = Charset.forName("UTF-8");
    
    public static String httpRequestString(String url, String username, String password, RequestMethod requestMethod, String body) throws IOException {
        return streamToString(httpRequestStream(url,username,password,requestMethod,body));
    }
    
    /**
     * 
     * @param url
     * @param username
     * @param password
     * @param requestMethod - must be GET, POST, or other RequestMethod
     * @param body - could be null
     * @return
     * @throws SempRequestException
     */
    public static InputStream httpRequestStream(String url, String username, String password, RequestMethod requestMethod, String body) throws IOException {
    	

    	HttpsURLConnection httpConnection = null;
        try {
        	
        	
        	// Create a trust manager that does not validate certificate chains
        	TrustManager[] trustAllCerts = new TrustManager[] { 
        	    new X509TrustManager() {     
        	        public java.security.cert.X509Certificate[] getAcceptedIssuers() { 
        	            return new X509Certificate[0];
        	        } 
        	        public void checkClientTrusted( 
        	            java.security.cert.X509Certificate[] certs, String authType) {
        	            } 
        	        public void checkServerTrusted( 
        	            java.security.cert.X509Certificate[] certs, String authType) {
        	        }
        	    } 
        	}; 

        	// Install the all-trusting trust manager
        	try {
        	    SSLContext sc = SSLContext.getInstance("SSL"); 
        	    sc.init(null, trustAllCerts, new java.security.SecureRandom()); 
        	    HttpsURLConnection.setDefaultSSLSocketFactory(sc.getSocketFactory());
        	} catch (GeneralSecurityException e) {
        	} 

            URL urlObj = new URL(url);
            httpConnection = (HttpsURLConnection)urlObj.openConnection();
           // httpConnection = (HttpURLConnection)urlObj.openConnection(); 
            httpConnection.setRequestMethod(requestMethod.name());
            httpConnection.setDoOutput(true);
            httpConnection.setConnectTimeout(10000);
            httpConnection.setReadTimeout(300000);  // 5 minutes
            
            httpConnection.setRequestProperty("Content-Type","application/json");
            httpConnection.setRequestProperty("Accept","application/json");
            httpConnection.setRequestProperty("janus_user","556547");
            httpConnection.setRequestProperty("janus_user_entitlements","18038");
            httpConnection.setRequestProperty("cookie",VisibilityServiceAgent.getJanusToken());

            httpConnection.connect();
            OutputStreamWriter osWriter = null;
            try {
                if (body != null && !body.isEmpty()) {
                    osWriter = new OutputStreamWriter(httpConnection.getOutputStream(),UTF8);
                    osWriter.write(body);
                    osWriter.flush();
                    osWriter.close();
                }
                return httpConnection.getInputStream();
            } finally {
                try {
                    if (osWriter != null) osWriter.close();
                } catch (IOException e) {}
            }
        } catch (IOException e) {
            httpConnection.getErrorStream();
            throw e;
        }
    }
    
    private static String streamToString(InputStream stream) {
        Reader reader = new InputStreamReader(new BufferedInputStream(stream),UTF8);
        Scanner scanner = null;
        // saw this method for efficiently reading a Stream to String from StackOverflow... time delta between streaming vs. not is very small now
        try {
            scanner = new Scanner(reader);
            scanner.useDelimiter("\\A");  // scan until "beginning of input boundary"
            String reply = scanner.hasNext() ? scanner.next() : "";
            return reply;
        } finally {
            scanner.close();
        }
    }
    
    private HttpUtils() {
        // can't instantiate
        throw new AssertionError("Not allowed to instantiate this class");
    }
}
-------------------------------------------------
GwmIdUtil
-------------

package com.solacesystems.jcsmp.samples.introsamples.jpm.util;

import java.util.ArrayList;
import java.util.List;

public class GwmIdUtil {

	public static String getGwmClientId(String accountId){
		
		String gwmClientId=null;
		if(accountId.equalsIgnoreCase("3011650")){
			gwmClientId="G0006330123";
//			gwmClientIds.add("G0006330123");
		}else if(accountId.equalsIgnoreCase("3030550")){
//			gwmClientIds.add("G0001504208");
			gwmClientId="G0001504208";
		}
		
		return gwmClientId;
	}
	
	public static List<String> getAccountId(String gwmClientId){
		
		List<String> accntIds=new ArrayList<>();
		if(gwmClientId.equalsIgnoreCase("G0006330123")){
			accntIds.add("3011650");
		}else if(gwmClientId.equalsIgnoreCase("G0001504208")){
			accntIds.add("3030550");
		}
		
		return accntIds;
	}
}
--------------------------------------------------------------------------------------------

Resources
----------
sampletxndata.json

{
  "ROI VIEW CONTRACT TRANS": [
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/30/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/30/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "4/3/17",
      "expiryDate": "7/3/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "30",
      "baseRate": "1.11",
      "interestRate": "1.21",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.253",
      "contractDescription": "LOANS                               @Jul 03 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/30/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/30/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "4/3/17",
      "expiryDate": "7/3/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "30",
      "baseRate": "1.13",
      "interestRate": "1.23",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.255",
      "contractDescription": "LOANS                               @Jul 03 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/30/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/30/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "4/3/17",
      "expiryDate": "7/3/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "30",
      "baseRate": "1.14",
      "interestRate": "1.24",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.259",
      "contractDescription": "LOANS                               @Jul 03 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/30/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/30/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "4/3/17",
      "expiryDate": "7/3/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "30",
      "baseRate": "1.11",
      "interestRate": "1.21",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.254",
      "contractDescription": "LOANS                               @Jul 03 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/30/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/30/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "4/3/17",
      "expiryDate": "7/3/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "30",
      "baseRate": "1.11",
      "interestRate": "1.21",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.26",
      "contractDescription": "LOANS                               @Jul 03 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/30/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/30/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "4/3/17",
      "expiryDate": "7/3/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "30",
      "baseRate": "1.13",
      "interestRate": "1.23",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.258",
      "contractDescription": "LOANS                               @Jul 03 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/30/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/30/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "4/3/17",
      "expiryDate": "7/3/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "30",
      "baseRate": "1.11",
      "interestRate": "1.21",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.251",
      "contractDescription": "LOANS                               @Jul 03 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/30/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/30/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "4/3/17",
      "expiryDate": "7/3/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "30",
      "baseRate": "1.12",
      "interestRate": "1.22",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.257",
      "contractDescription": "LOANS                               @Jul 03 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/30/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/30/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "4/3/17",
      "expiryDate": "7/3/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "30",
      "baseRate": "1.1",
      "interestRate": "1.2",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.252",
      "contractDescription": "LOANS                               @Jul 03 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/30/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/30/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "4/3/17",
      "expiryDate": "7/3/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "30",
      "baseRate": "1.14",
      "interestRate": "1.24",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.256",
      "contractDescription": "LOANS                               @Jul 03 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/29/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/29/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "3/31/17",
      "expiryDate": "6/30/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "28",
      "baseRate": "1.1",
      "interestRate": "1.2",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.242",
      "contractDescription": "LOANS                               @Jun 30 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/29/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/29/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "3/31/17",
      "expiryDate": "6/30/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "28",
      "baseRate": "1.13",
      "interestRate": "1.23",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.248",
      "contractDescription": "LOANS                               @Jun 30 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/29/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/29/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "3/31/17",
      "expiryDate": "6/30/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "28",
      "baseRate": "1.11",
      "interestRate": "1.21",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.241",
      "contractDescription": "LOANS                               @Jun 30 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/29/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/29/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "3/31/17",
      "expiryDate": "6/30/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "28",
      "baseRate": "1.13",
      "interestRate": "1.23",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.245",
      "contractDescription": "LOANS                               @Jun 30 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/29/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/29/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "3/31/17",
      "expiryDate": "6/30/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "28",
      "baseRate": "1.14",
      "interestRate": "1.24",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.249",
      "contractDescription": "LOANS                               @Jun 30 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/29/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/29/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "3/27/17",
      "expiryDate": "6/27/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "31",
      "baseRate": "1.11",
      "interestRate": "1.21",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.24",
      "contractDescription": "LOANS                               @Jun 27 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/29/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/29/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "3/31/17",
      "expiryDate": "6/30/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "28",
      "baseRate": "1.11",
      "interestRate": "1.21",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.244",
      "contractDescription": "LOANS                               @Jun 30 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/29/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/29/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "3/31/17",
      "expiryDate": "6/30/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "28",
      "baseRate": "1.11",
      "interestRate": "1.21",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.243",
      "contractDescription": "LOANS                               @Jun 30 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/29/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/29/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "3/31/17",
      "expiryDate": "6/30/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "28",
      "baseRate": "1.14",
      "interestRate": "1.24",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.246",
      "contractDescription": "LOANS                               @Jun 30 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/29/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/29/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "3/31/17",
      "expiryDate": "6/30/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "28",
      "baseRate": "1.12",
      "interestRate": "1.22",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.247",
      "contractDescription": "LOANS                               @Jun 30 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/29/17",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/29/17",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "3/31/17",
      "expiryDate": "6/30/17",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "28",
      "baseRate": "1.11",
      "interestRate": "1.21",
      "margin": "0.1",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.25",
      "contractDescription": "LOANS                               @Jun 30 2017 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "11/21/16",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "11/21/16",
      "rubricAccountId": "0",
      "transactionAmount": "6000000",
      "valueDate": "11/21/16",
      "expiryDate": "11/21/16",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "69",
      "baseRate": "1.00E-05",
      "interestRate": "0.75001",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.232",
      "contractDescription": "LOANS                               @Nov 21 2016 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3030550",
      "systemDate": "9/15/16",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "9/15/16",
      "rubricAccountId": "0",
      "transactionAmount": "3.75E+07",
      "valueDate": "9/15/16",
      "expiryDate": "9/15/16",
      "contractTypeId": "601",
      "originalContractId": "0",
      "settlementDate": "9/15/16",
      "numberOfDays": "336",
      "baseRate": "0",
      "interestRate": "0",
      "margin": "0",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.24",
      "contractDescription": "GUARANTEES ISSUED - CLIENTS         @Sep 15 2016 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3030550",
      "systemDate": "9/15/16",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "9/15/16",
      "rubricAccountId": "0",
      "transactionAmount": "-3.75E+07",
      "valueDate": "9/15/16",
      "expiryDate": "10/16/23",
      "contractTypeId": "601",
      "originalContractId": "0",
      "numberOfDays": "2587",
      "baseRate": "0",
      "interestRate": "0",
      "margin": "0",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.25",
      "contractDescription": "GUARANTEES ISSUED - CLIENTS         @Oct 16 2023 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "9/9/16",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "9/9/16",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "9/13/16",
      "expiryDate": "12/13/16",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "91",
      "baseRate": "1.00E-05",
      "interestRate": "0.75001",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.232",
      "contractDescription": "LOANS                               @Dec 13 2016 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "8/29/16",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "8/29/16",
      "rubricAccountId": "0",
      "transactionAmount": "6000000",
      "valueDate": "9/1/16",
      "expiryDate": "9/1/16",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "8/29/16",
      "numberOfDays": "92",
      "baseRate": "1.00E-05",
      "interestRate": "0.90001",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.231",
      "contractDescription": "LOANS                               @Sep 01 2016 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "5/31/16",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "5/31/16",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "6/1/16",
      "expiryDate": "9/1/16",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "92",
      "baseRate": "1.00E-05",
      "interestRate": "0.90001",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.231",
      "contractDescription": "LOANS                               @Sep 01 2016 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "5/30/16",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "5/30/16",
      "rubricAccountId": "0",
      "transactionAmount": "6000000",
      "valueDate": "6/1/16",
      "expiryDate": "6/1/16",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "5/30/16",
      "numberOfDays": "92",
      "baseRate": "1.00E-05",
      "interestRate": "0.90001",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.23",
      "contractDescription": "LOANS                               @Jun 01 2016 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "2/29/16",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "2/29/16",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "3/1/16",
      "expiryDate": "6/1/16",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "92",
      "baseRate": "1.00E-05",
      "interestRate": "0.90001",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.23",
      "contractDescription": "LOANS                               @Jun 01 2016 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "2/25/16",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "2/25/16",
      "rubricAccountId": "0",
      "transactionAmount": "6000000",
      "valueDate": "3/1/16",
      "expiryDate": "3/1/16",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "2/25/16",
      "numberOfDays": "91",
      "baseRate": "1.00E-05",
      "interestRate": "0.90001",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.229",
      "contractDescription": "LOANS                               @Mar 01 2016 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "12/1/15",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "12/1/15",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "12/1/15",
      "expiryDate": "3/1/16",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "91",
      "baseRate": "1.00E-05",
      "interestRate": "0.90001",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.229",
      "contractDescription": "LOANS                               @Mar 01 2016 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "11/26/15",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "11/26/15",
      "rubricAccountId": "0",
      "transactionAmount": "6000000",
      "valueDate": "12/1/15",
      "expiryDate": "12/1/15",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "11/26/15",
      "numberOfDays": "61",
      "baseRate": "1.00E-05",
      "interestRate": "0.90001",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.228",
      "contractDescription": "LOANS                               @Dec 01 2015 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3030550",
      "systemDate": "10/16/15",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "10/15/15",
      "rubricAccountId": "0",
      "transactionAmount": "-3.75E+07",
      "valueDate": "10/15/15",
      "expiryDate": "10/17/16",
      "contractTypeId": "601",
      "originalContractId": "0",
      "numberOfDays": "368",
      "baseRate": "0",
      "interestRate": "0",
      "margin": "0",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.24",
      "contractDescription": "GUARANTEES ISSUED - CLIENTS         @Oct 17 2016 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "9/30/15",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "9/30/15",
      "rubricAccountId": "0",
      "transactionAmount": "-6000000",
      "valueDate": "10/1/15",
      "expiryDate": "12/1/15",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "61",
      "baseRate": "1.00E-05",
      "interestRate": "0.90001",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.228",
      "contractDescription": "LOANS                               @Dec 01 2015 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "9/29/15",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "11/30/15",
      "rubricAccountId": "0",
      "transactionAmount": "6500000",
      "valueDate": "9/30/15",
      "expiryDate": "9/30/15",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "11/30/15",
      "numberOfDays": "33",
      "baseRate": "1.00E-05",
      "interestRate": "0.90001",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.227",
      "contractDescription": "LOANS                               @Sep 30 2015 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "8/26/15",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "8/26/15",
      "rubricAccountId": "0",
      "transactionAmount": "-6500000",
      "valueDate": "8/28/15",
      "expiryDate": "11/30/15",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "94",
      "baseRate": "1.00E-05",
      "interestRate": "0.90001",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.227",
      "contractDescription": "LOANS                               @Nov 30 2015 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "8/25/15",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "8/25/15",
      "rubricAccountId": "0",
      "transactionAmount": "6500000",
      "valueDate": "8/28/15",
      "expiryDate": "8/28/15",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "8/25/15",
      "numberOfDays": "92",
      "baseRate": "1.00E-05",
      "interestRate": "0.90001",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.226",
      "contractDescription": "LOANS                               @Aug 28 2015 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "5/28/15",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "5/28/15",
      "rubricAccountId": "0",
      "transactionAmount": "-6500000",
      "valueDate": "5/28/15",
      "expiryDate": "8/28/15",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "92",
      "baseRate": "1.00E-05",
      "interestRate": "0.90001",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.226",
      "contractDescription": "LOANS                               @Aug 28 2015 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "5/25/15",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "5/25/15",
      "rubricAccountId": "0",
      "transactionAmount": "6500000",
      "valueDate": "5/28/15",
      "expiryDate": "5/28/15",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "5/25/15",
      "numberOfDays": "30",
      "baseRate": "1.00E-05",
      "interestRate": "0.90001",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.225",
      "contractDescription": "LOANS                               @May 28 2015 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "4/27/15",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "4/27/15",
      "rubricAccountId": "0",
      "transactionAmount": "-6500000",
      "valueDate": "4/28/15",
      "expiryDate": "5/28/15",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "30",
      "baseRate": "1.00E-05",
      "interestRate": "0.90001",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.225",
      "contractDescription": "LOANS                               @May 28 2015 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "4/15/15",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "4/15/15",
      "rubricAccountId": "0",
      "transactionAmount": "6500000",
      "valueDate": "4/20/15",
      "expiryDate": "4/20/15",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "4/15/15",
      "numberOfDays": "91",
      "baseRate": "0.07",
      "interestRate": "0.97",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.224",
      "contractDescription": "LOANS                               @Apr 20 2015 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "1/15/15",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "1/15/15",
      "rubricAccountId": "0",
      "transactionAmount": "-6500000",
      "valueDate": "1/19/15",
      "expiryDate": "4/20/15",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "91",
      "baseRate": "0.07",
      "interestRate": "0.97",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.224",
      "contractDescription": "LOANS                               @Apr 20 2015 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "1/14/15",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "1/14/15",
      "rubricAccountId": "0",
      "transactionAmount": "6500000",
      "valueDate": "1/19/15",
      "expiryDate": "1/19/15",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "1/14/15",
      "numberOfDays": "33",
      "baseRate": "0.03",
      "interestRate": "0.93",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.223",
      "contractDescription": "LOANS                               @Jan 19 2015 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "12/16/14",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "12/16/14",
      "rubricAccountId": "0",
      "transactionAmount": "-6500000",
      "valueDate": "12/17/14",
      "expiryDate": "1/19/15",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "33",
      "baseRate": "0.03",
      "interestRate": "0.93",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.223",
      "contractDescription": "LOANS                               @Jan 19 2015 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "12/15/14",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "12/15/14",
      "rubricAccountId": "0",
      "transactionAmount": "6500000",
      "valueDate": "12/17/14",
      "expiryDate": "12/17/14",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "12/15/14",
      "numberOfDays": "30",
      "baseRate": "0.01",
      "interestRate": "0.91",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.222",
      "contractDescription": "LOANS                               @Dec 17 2014 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "11/14/14",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "11/14/14",
      "rubricAccountId": "0",
      "transactionAmount": "-6500000",
      "valueDate": "11/17/14",
      "expiryDate": "12/17/14",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "30",
      "baseRate": "0.01",
      "interestRate": "0.91",
      "margin": "0.9",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.222",
      "contractDescription": "LOANS                               @Dec 17 2014 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "11/12/14",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "11/12/14",
      "rubricAccountId": "0",
      "transactionAmount": "6500000",
      "valueDate": "11/17/14",
      "expiryDate": "11/17/14",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "11/12/14",
      "numberOfDays": "32",
      "baseRate": "0.01",
      "interestRate": "0.76",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.221",
      "contractDescription": "LOANS                               @Nov 17 2014 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "10/14/14",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "10/14/14",
      "rubricAccountId": "0",
      "transactionAmount": "-6500000",
      "valueDate": "10/16/14",
      "expiryDate": "11/17/14",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "32",
      "baseRate": "0.01",
      "interestRate": "0.76",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.221",
      "contractDescription": "LOANS                               @Nov 17 2014 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "10/13/14",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "10/13/14",
      "rubricAccountId": "0",
      "transactionAmount": "6500000",
      "valueDate": "10/16/14",
      "expiryDate": "10/16/14",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "10/13/14",
      "numberOfDays": "30",
      "baseRate": "0.01",
      "interestRate": "0.76",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.22",
      "contractDescription": "LOANS                               @Oct 16 2014 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "9/15/14",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "9/15/14",
      "rubricAccountId": "0",
      "transactionAmount": "-6500000",
      "valueDate": "9/16/14",
      "expiryDate": "10/16/14",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "30",
      "baseRate": "0.01",
      "interestRate": "0.76",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.22",
      "contractDescription": "LOANS                               @Oct 16 2014 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "9/11/14",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "9/11/14",
      "rubricAccountId": "0",
      "transactionAmount": "6500000",
      "valueDate": "9/16/14",
      "expiryDate": "9/16/14",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "9/11/14",
      "numberOfDays": "92",
      "baseRate": "0.22",
      "interestRate": "0.97",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.219",
      "contractDescription": "LOANS                               @Sep 16 2014 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "6/26/14",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "6/26/14",
      "rubricAccountId": "0",
      "transactionAmount": "599821",
      "valueDate": "6/26/14",
      "expiryDate": "6/26/14",
      "contractTypeId": "601",
      "originalContractId": "0",
      "settlementDate": "6/26/14",
      "numberOfDays": "31",
      "baseRate": "0",
      "interestRate": "0",
      "margin": "0",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.21",
      "contractDescription": "GUARANTEES ISSUED - CLIENTS         @Jun 26 2014 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "6/16/14",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "6/16/14",
      "rubricAccountId": "0",
      "transactionAmount": "-6500000",
      "valueDate": "6/16/14",
      "expiryDate": "9/16/14",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "92",
      "baseRate": "0.22",
      "interestRate": "0.97",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.219",
      "contractDescription": "LOANS                               @Sep 16 2014 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "6/11/14",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "6/11/14",
      "rubricAccountId": "0",
      "transactionAmount": "6500000",
      "valueDate": "6/16/14",
      "expiryDate": "6/16/14",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "6/11/14",
      "numberOfDays": "32",
      "baseRate": "0.27",
      "interestRate": "1.02",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.218",
      "contractDescription": "LOANS                               @Jun 16 2014 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "5/27/14",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "5/26/14",
      "rubricAccountId": "0",
      "transactionAmount": "-599821",
      "valueDate": "5/26/14",
      "expiryDate": "4/30/15",
      "contractTypeId": "601",
      "originalContractId": "0",
      "numberOfDays": "339",
      "baseRate": "0",
      "interestRate": "0",
      "margin": "0",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.21",
      "contractDescription": "GUARANTEES ISSUED - CLIENTS         @Apr 30 2015 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "5/15/14",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "5/15/14",
      "rubricAccountId": "0",
      "transactionAmount": "-6500000",
      "valueDate": "5/15/14",
      "expiryDate": "6/16/14",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "32",
      "baseRate": "0.27",
      "interestRate": "1.02",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.218",
      "contractDescription": "LOANS                               @Jun 16 2014 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "5/12/14",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "5/12/14",
      "rubricAccountId": "0",
      "transactionAmount": "6500000",
      "valueDate": "5/14/14",
      "expiryDate": "5/14/14",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "5/12/14",
      "numberOfDays": "30",
      "baseRate": "0.25",
      "interestRate": "1",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.217",
      "contractDescription": "LOANS                               @May 14 2014 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "4/11/14",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "4/11/14",
      "rubricAccountId": "0",
      "transactionAmount": "-6500000",
      "valueDate": "4/14/14",
      "expiryDate": "5/14/14",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "30",
      "baseRate": "0.25",
      "interestRate": "1",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.217",
      "contractDescription": "LOANS                               @May 14 2014 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "4/9/14",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "4/9/14",
      "rubricAccountId": "0",
      "transactionAmount": "6500000",
      "valueDate": "4/14/14",
      "expiryDate": "4/14/14",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "4/9/14",
      "numberOfDays": "91",
      "baseRate": "0.28",
      "interestRate": "1.03",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.216",
      "contractDescription": "LOANS                               @Apr 14 2014 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "1/13/14",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "1/13/14",
      "rubricAccountId": "0",
      "transactionAmount": "-6500000",
      "valueDate": "1/13/14",
      "expiryDate": "4/14/14",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "91",
      "baseRate": "0.28",
      "interestRate": "1.03",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.216",
      "contractDescription": "LOANS                               @Apr 14 2014 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "1/8/14",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "1/8/14",
      "rubricAccountId": "0",
      "transactionAmount": "6500000",
      "valueDate": "1/13/14",
      "expiryDate": "1/13/14",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "1/8/14",
      "numberOfDays": "94",
      "baseRate": "0.34",
      "interestRate": "1.09",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.214",
      "contractDescription": "LOANS                               @Jan 13 2014 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "7/11/13",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "7/11/13",
      "rubricAccountId": "0",
      "transactionAmount": "-6500000",
      "valueDate": "7/11/13",
      "expiryDate": "1/13/14",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "92",
      "baseRate": "0.34",
      "interestRate": "1.09",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.214",
      "contractDescription": "LOANS                               @Jan 13 2014 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "6/25/13",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "6/25/13",
      "rubricAccountId": "0",
      "transactionAmount": "6500000",
      "valueDate": "6/28/13",
      "expiryDate": "6/28/13",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "6/25/13",
      "numberOfDays": "179",
      "baseRate": "0.32",
      "interestRate": "1.07",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.212",
      "contractDescription": "LOANS                               @Jun 28 2013 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "3/21/13",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "3/11/13",
      "rubricAccountId": "0",
      "transactionAmount": "-875000",
      "valueDate": "3/11/13",
      "expiryDate": "8/31/18",
      "contractTypeId": "601",
      "originalContractId": "0",
      "numberOfDays": "1999",
      "baseRate": "0",
      "interestRate": "0",
      "margin": "0",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.2",
      "contractDescription": "GUARANTEES ISSUED - CLIENTS         @Aug 31 2018 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "12/28/12",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "12/28/12",
      "rubricAccountId": "0",
      "transactionAmount": "-6500000",
      "valueDate": "12/31/12",
      "expiryDate": "6/28/13",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "179",
      "baseRate": "0.32",
      "interestRate": "1.07",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.212",
      "contractDescription": "LOANS                               @Jun 28 2013 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "12/26/12",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "12/26/12",
      "rubricAccountId": "0",
      "transactionAmount": "6500000",
      "valueDate": "12/31/12",
      "expiryDate": "12/31/12",
      "contractTypeId": "141",
      "originalContractId": "0",
      "settlementDate": "12/26/12",
      "numberOfDays": "153",
      "baseRate": "0.63",
      "interestRate": "1.38",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.21",
      "contractDescription": "LOANS                               @Dec 31 2012 12:00AM",
      "transactionCurrencyCd": "EUR"
    },
    {
      "businessSystem": "OLY",
      "deleteIndicator": "N",
      "entityCode": "FRA",
      "accountId": "3011650",
      "systemDate": "7/31/12",
      "reversal": "N",
      "transactionAssetType": "Contract",
      "operationDate": "7/31/12",
      "rubricAccountId": "0",
      "transactionAmount": "-6500000",
      "valueDate": "7/31/12",
      "expiryDate": "12/31/12",
      "contractTypeId": "141",
      "originalContractId": "0",
      "numberOfDays": "153",
      "baseRate": "0.63",
      "interestRate": "1.38",
      "margin": "0.75",
      "taxRate": "0",
      "feeRate": "0",
      "commissionRate": "0",
      "contractReference": "978.21",
      "contractDescription": "LOANS                               @Dec 31 2012 12:00AM",
      "transactionCurrencyCd": "EUR"
    }
  ]
}



--------------------------------------------------------------

GWMIDS
-----

{
  "reqGwmIds":["G0006330123", "G0001504208"]
}

--------------------------------

LIBS

apache-commons-lang.jar
commons-codec-1.9.jar
commons-logging-1.2.jar
janus-java-sdk-4.7.0.jar
javax.json-1.0.4.jar
javax.json-api-1.0.jar
sol-jcsmp-10.0.2.jar

