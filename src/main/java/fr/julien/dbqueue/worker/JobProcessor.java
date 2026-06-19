package fr.julien.dbqueue.worker;

import fr.julien.dbqueue.core.Job;

/**
 * Implémentation métier pour un type de job donné.
 * Jeter une exception = échec récupérable → la logique de retry/DLQ
 * du {@link JobWorker} prendra le relais.
 */
public interface JobProcessor {

    /** Type de job géré (doit correspondre à {@link Job#type()}). */
    String type();

    void process(Job job) throws Exception;
}
