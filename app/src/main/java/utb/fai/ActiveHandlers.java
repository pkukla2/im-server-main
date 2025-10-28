package utb.fai;

import java.util.*;
import java.util.concurrent.*;

public class ActiveHandlers {
    private static final long serialVersionUID = 1L;

    // přidáme mapu jméno -> handler pro priváty a zároveň množinu všech handlerů
    private HashSet<SocketHandler> activeHandlersSet = new HashSet<SocketHandler>();
    private HashMap<String, SocketHandler> nameMap = new HashMap<>();

    /**
     * sendMessageToAll - pošle zprávu všem aktivním klientům kromě sebe sama,
     * ale pouze těm, kteří sdílejí alespoň jednu skupinu s odesílatelem.
     */
    synchronized void sendMessageToAll(SocketHandler sender, String message) {
        for (SocketHandler handler : activeHandlersSet) // pro všechny aktivní handlery
            if (handler != sender) {
                // pošleme jen pokud je společná alespoň jedna skupina
                boolean common = false;
                for (String g : sender.groups)
                    if (handler.groups.contains(g)) {
                        common = true;
                        break;
                    }
                if (!common)
                    continue;
                if (!handler.messages.offer(message)) // zkus přidat zprávu do fronty jeho zpráv
                    System.err.printf("Client %s message queue is full, dropping the message!\n", handler.clientID);
            }
    }

    /**
     * registerName - zkusí zaregistrovat jméno pro handler.
     * 
     * @return true pokud bylo jméno volné a zaregistrováno.
     */
    synchronized boolean registerName(String name, SocketHandler handler) {
        if (nameMap.containsKey(name))
            return false;
        nameMap.put(name, handler);
        handler.name = name;
        return true;
    }

    /**
     * changeName - změní jméno handleru (pokud nové není obsazené).
     * 
     * @return true pokud změna proběhla úspěšně.
     */
    synchronized boolean changeName(String oldName, String newName, SocketHandler handler) {
        if (oldName != null && oldName.equals(newName))
            return true;
        if (nameMap.containsKey(newName))
            return false;
        if (oldName != null)
            nameMap.remove(oldName);
        nameMap.put(newName, handler);
        handler.name = newName;
        return true;
    }

    /**
     * getByName - vrátí handler registrovaný pod jménem nebo null.
     */
    synchronized SocketHandler getByName(String name) {
        return nameMap.get(name);
    }

    /**
     * sendPrivate - pošle privátní zprávu cílovému jménu.
     * 
     * @return true pokud příjemce existoval a bylo zkuseno vložit zprávu do jeho fronty.
     */
    synchronized boolean sendPrivate(SocketHandler sender, String targetName, String message) {
        SocketHandler target = nameMap.get(targetName);
        if (target == null)
            return false;
        String formatted = "[" + sender.name + "] >> " + message;
        if (!target.messages.offer(formatted)) {
            System.err.printf("Client %s message queue is full, dropping private message!\n", target.clientID);
        }
        return true;
    }

    /**
     * add přidá do množiny aktivních handlerů nový handler.
     */
    synchronized boolean add(SocketHandler handler) {
        return activeHandlersSet.add(handler);
    }

    /**
     * remove odebere z množiny aktivních handlerů handler a zároveň uvolní jméno.
     */
    synchronized boolean remove(SocketHandler handler) {
        if (handler.name != null)
            nameMap.remove(handler.name);
        return activeHandlersSet.remove(handler);
    }
}
