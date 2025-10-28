package utb.fai;

import java.io.*;
import java.net.*;
import java.util.concurrent.*;
import java.util.*;

public class SocketHandler {
	/** mySocket je socket, o který se bude tento SocketHandler starat */
	Socket mySocket;

	/** client ID je øetìzec ve formátu <IP_adresa>:<port> */
	String clientID;

	/**
	 * activeHandlers je reference na mnoinu vech právì bìících SocketHandlerù.
	 * Potøebujeme si ji udrovat, abychom mohli zprávu od tohoto klienta
	 * poslat vem ostatním!
	 */
	ActiveHandlers activeHandlers;

	/**
	 * messages je fronta pøíchozích zpráv, kterou musí mít kadý klient svoji
	 * vlastní - pokud bude je pøetíená nebo nefunkèní klientova sí,
	 * èekají zprávy na doruèení právì ve frontì messages
	 */
	ArrayBlockingQueue<String> messages = new ArrayBlockingQueue<String>(20);

	/**
	 * startSignal je synchronizaèní závora, která zaøizuje, aby oba tasky
	 * OutputHandler.run() a InputHandler.run() zaèaly ve stejný okamik.
	 */
	CountDownLatch startSignal = new CountDownLatch(2);

	/** outputHandler.run() se bude starat o OutputStream mého socketu */
	OutputHandler outputHandler = new OutputHandler();
	/** inputHandler.run() se bude starat o InputStream mého socketu */
	InputHandler inputHandler = new InputHandler();
	/**
	 * protoe v outputHandleru nedovedu detekovat uzavøení socketu, pomùe mi
	 * inputFinished
	 */
	volatile boolean inputFinished = false;

	// nová pole pro uživatelské jméno a skupiny (rooms)
	String name = null; // uživatelské jméno (bez mezer) - null dokud není nastaveno
	Set<String> groups = new HashSet<String>();

	public SocketHandler(Socket mySocket, ActiveHandlers activeHandlers) {
		this.mySocket = mySocket;
		clientID = mySocket.getInetAddress().toString() + ":" + mySocket.getPort();
		this.activeHandlers = activeHandlers;
	}

	class OutputHandler implements Runnable {
		public void run() {
			OutputStreamWriter writer;
			try {
				System.err.println("DBG>Output handler starting for " + clientID);
				startSignal.countDown();
				startSignal.await();
				System.err.println("DBG>Output handler running for " + clientID);
				writer = new OutputStreamWriter(mySocket.getOutputStream(), "UTF-8");
				// pozdrav a prompt pro zadání jména
				writer.write("\nYou are connected from " + clientID + "\n");
				writer.write("Please enter your name (no spaces) or type '#setMyName <name>'\n");
				writer.flush();
				while (!inputFinished) {
					String m = messages.take();// blokující čtení
					writer.write(m + "\r\n");
					writer.flush();
					System.err.println("DBG>Message sent to " + clientID + ":" + m + "\n");
				}
			} catch (IOException e) {
				e.printStackTrace();
			} catch (InterruptedException e) {
				e.printStackTrace();
			}
			System.err.println("DBG>Output handler for " + clientID + " has finished.");

		}
	}

	class InputHandler implements Runnable {
		public void run() {
			try {
				System.err.println("DBG>Input handler starting for " + clientID);
				startSignal.countDown();
				startSignal.await();
				System.err.println("DBG>Input handler running for " + clientID);
				String request = "";
				// nejprve požadavek na jméno (dokud není nastaveno)
				BufferedReader reader = new BufferedReader(new InputStreamReader(mySocket.getInputStream(), "UTF-8"));

				// loop pro získání jména (buď první řádek nebo #setMyName)
				while (name == null && (request = reader.readLine()) != null) {
					request = request.trim();
					if (request.isEmpty()) {
						messages.offer("Name cannot be empty. Please enter your name:");
						continue;
					}
					String candidate = null;
					if (request.startsWith("#setMyName")) {
						String[] parts = request.split("\\s+", 2);
						if (parts.length < 2) {
							messages.offer("Usage: #setMyName <name>");
							continue;
						}
						candidate = parts[1].trim();
					} else {
						candidate = request;
					}
					if (candidate.contains(" ")) {
						messages.offer("Name must not contain spaces. Try again:");
						continue;
					}
					// zkus registrovat jméno
					boolean ok = activeHandlers.registerName(candidate, SocketHandler.this);
					if (!ok) {
						messages.offer("Name '" + candidate + "' is already taken. Choose another:");
						continue;
					}
					// úspěšné nastavení jména
					groups.add("public"); // automaticky do public
					activeHandlers.add(SocketHandler.this); // až po nastavení jména přidáme do aktivních
					messages.offer("Welcome, " + candidate + "! You joined group 'public'.");
					// optional: oznámit ostatním v public
					activeHandlers.sendMessageToAll(SocketHandler.this, "[SERVER] User '" + name + "' has joined group 'public'");
					break;
				}

				// pokud klient zavřel spojení během zadávání jména
				if (request == null) {
					inputFinished = true;
					messages.offer("OutputHandler, wakeup and die!");
					return;
				}

				// zpracování příchozích zpráv a příkazů
				while ((request = reader.readLine()) != null) {
					request = request.trim();
					if (request.isEmpty()) continue;
					// příkazy začínají '#'
					if (request.startsWith("#")) {
						if (request.startsWith("#setMyName")) {
							String[] parts = request.split("\\s+", 2);
							if (parts.length < 2) {
								messages.offer("Usage: #setMyName <name>");
								continue;
							}
							String newName = parts[1].trim();
							if (newName.contains(" ")) {
								messages.offer("Name must not contain spaces.");
								continue;
							}
							boolean changed = activeHandlers.changeName(name, newName, SocketHandler.this);
							if (!changed) {
								messages.offer("Name '" + newName + "' is already taken.");
							} else {
								messages.offer("Your name changed to: " + newName);
								activeHandlers.sendMessageToAll(SocketHandler.this, "[SERVER] User changed name to '" + newName + "'");
							}
						} else if (request.startsWith("#sendPrivate")) {
							String[] parts = request.split("\\s+", 3);
							if (parts.length < 3) {
								messages.offer("Usage: #sendPrivate <name> <message>");
								continue;
							}
							String target = parts[1].trim();
							String msg = parts[2].trim();
							boolean sent = activeHandlers.sendPrivate(SocketHandler.this, target, msg);
							if (!sent) {
								messages.offer("User '" + target + "' not found.");
							} else {
								messages.offer("[to " + target + "] >> " + msg);
							}
						} else if (request.startsWith("#join")) {
							String[] parts = request.split("\\s+", 2);
							if (parts.length < 2) {
								messages.offer("Usage: #join <group>");
								continue;
							}
							String g = parts[1].trim();
							if (g.isEmpty()) { messages.offer("Group name cannot be empty."); continue; }
							if (groups.add(g)) {
								messages.offer("Joined group '" + g + "'");
							} else {
								messages.offer("Already in group '" + g + "'");
							}
						} else if (request.startsWith("#leave")) {
							String[] parts = request.split("\\s+", 2);
							if (parts.length < 2) {
								messages.offer("Usage: #leave <group>");
								continue;
							}
							String g = parts[1].trim();
							if (groups.remove(g)) {
								messages.offer("Left group '" + g + "'");
							} else {
								messages.offer("You are not in group '" + g + "'");
							}
						} else if (request.startsWith("#groups")) {
							String list = String.join(",", groups);
							messages.offer(list);
						} else {
							messages.offer("Unknown command: " + request);
						}
					} else {
						// obyčejná zpráva - pošleme ji pouze uživatelům ve stejných skupinách
						String formatted = "[" + name + "] >> " + request;
						System.out.println(formatted);
						activeHandlers.sendMessageToAll(SocketHandler.this, formatted);
					}
				}
				// klient zavřel spojení
				inputFinished = true;
				messages.offer("OutputHandler, wakeup and die!");
			} catch (UnknownHostException e) {
				e.printStackTrace();
			} catch (IOException e) {
				e.printStackTrace();
			} catch (InterruptedException e) {
				e.printStackTrace();
			} finally {
				// remove yourself from the set of activeHandlers
				synchronized (activeHandlers) {
					activeHandlers.remove(SocketHandler.this);
				}
			}
			System.err.println("DBG>Input handler for " + clientID + " has finished.");
		}

	}
}
