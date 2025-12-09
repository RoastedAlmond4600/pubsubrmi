package exceptions;

public class NoSpaceLeftException extends Exception {
   public NoSpaceLeftException(String errorMessage) {
    super(errorMessage);
   } 
}
