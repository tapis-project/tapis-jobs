package edu.utexas.tacc.tapis.jobs.stagers.singularity;

import org.apache.commons.lang3.StringUtils;
import edu.utexas.tacc.tapis.jobs.model.Job;
import edu.utexas.tacc.tapis.jobs.utils.JobUtils;
import static edu.utexas.tacc.tapis.shared.utils.TapisUtils.conditionalQuote;

// Class to support jobs of type BATCH singularity run
public final class SingularityRunSlurmCmd
  extends AbstractSingularityExecCmd
  implements ISingularityRun
{
    /* ********************************************************************** */
    /*                              Constants                                 */
    /* ********************************************************************** */

    /* ********************************************************************** */
    /*                             Constructors                               */
    /* ********************************************************************** */

    /* ********************************************************************** */
    /*                             Public Methods                             */
    /* ********************************************************************** */
    /* ---------------------------------------------------------------------- */
    /* generateExecCmd:                                                       */
    /* ---------------------------------------------------------------------- */
    @Override
    public String generateExecCmd(Job job) 
    {
        // The generated singularity run command text:
        //
        //   singularity run [run options...] <container> [args]

        // ------ Create the command buffer.
        final int capacity = 1024;
        StringBuilder buf = new StringBuilder(capacity);

        // ------ Start the command text.
        String cmdPrefix = job.getMpiOrCmdPrefixPadded(); // empty or string w/trailing space
        buf.append(cmdPrefix).append("singularity run");

        // ------ Fill in environment variables.
        buf.append(JobUtils.generateEnvVarCommandLineArgs(getEnv()));

        // ------ Fill in the common user-specified arguments.
        addCommonExecArgs(buf);

        // ------ Fill in command-specific user-specified arguments.
        addRunSpecificArgs(buf);

        // ------ Assign image.
        buf.append(" ");
        buf.append(conditionalQuote(getImage()));

        // ------ Assign application arguments.
        if (!StringUtils.isBlank(getAppArguments()))
            buf.append(getAppArguments()); // begins with space char

        return buf.toString();
    }

    /* ---------------------------------------------------------------------- */
    /* generateEnvVarFileContent:                                             */
    /* ---------------------------------------------------------------------- */
    @Override
    public String generateEnvVarFileContent() {
        return JobUtils.generateEnvVarFileContentForSingularity(getEnv(), true);
    }
}
