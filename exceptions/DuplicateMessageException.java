package exceptions;

public class DuplicateMessageException extends Exception {
   public DuplicateMessageException(String errorMessage) {
    super(errorMessage);
   } 
}
